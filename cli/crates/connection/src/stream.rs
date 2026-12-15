use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use eventsource_stream::{EventStream, EventStreamError};
use futures_core::Stream;
use http_body::Body as _;

pub const EVENT_MAX_BYTES: usize = protocol::connection::MESSAGE_MAX_BYTES;

pub const TOOL_EVENT_MAX_BYTES: usize = protocol::tool::limits::EXECUTE_SSE_JSON_BYTES;

#[derive(Debug, Clone)]
pub struct EventLimit(Arc<AtomicUsize>);

impl EventLimit {
    pub fn new(max_data_bytes: usize) -> EventLimit {
        EventLimit(Arc::new(AtomicUsize::new(max_data_bytes)))
    }

    pub fn set(&self, max_data_bytes: usize) {
        self.0.store(max_data_bytes, Ordering::SeqCst);
    }

    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

const DATA_PREFIX_BYTES: usize = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Overflow {
    #[error("a line is longer than the event limit allows")]
    LineTooLong,
    #[error("an event's data is over the event limit")]
    DataTooLarge,
}

#[derive(Debug)]
pub enum End {
    Closed,
    Overflow(Overflow),
}

struct BoundedLines<S> {
    chunks: S,
    limit: EventLimit,
    line: Vec<u8>,
    after_cr: bool,
    first_line: bool,
    data_bytes: Option<usize>,
    lines: std::collections::VecDeque<String>,
    failed: Option<Overflow>,
    ended: bool,
}

impl<S> BoundedLines<S> {
    fn new(chunks: S, limit: EventLimit) -> BoundedLines<S> {
        BoundedLines {
            chunks,
            limit,
            line: Vec::new(),
            after_cr: false,
            first_line: true,
            data_bytes: None,
            lines: std::collections::VecDeque::new(),
            failed: None,
            ended: false,
        }
    }

    fn push(&mut self, mut chunk: &[u8]) -> Result<(), Overflow> {
        while !chunk.is_empty() {
            if std::mem::take(&mut self.after_cr) && chunk[0] == b'\n' {
                chunk = &chunk[1..];
                continue;
            }
            match chunk.iter().position(|byte| matches!(byte, b'\n' | b'\r')) {
                Some(end) => {
                    self.extend(&chunk[..end])?;
                    self.after_cr = chunk[end] == b'\r';
                    self.end_line()?;
                    chunk = &chunk[end + 1..];
                }
                None => {
                    self.extend(chunk)?;
                    chunk = &[];
                }
            }
        }
        Ok(())
    }

    fn extend(&mut self, bytes: &[u8]) -> Result<(), Overflow> {
        if self.line.len() + bytes.len() > self.limit.get() + DATA_PREFIX_BYTES {
            return Err(Overflow::LineTooLong);
        }
        self.line.extend_from_slice(bytes);
        Ok(())
    }

    fn end_line(&mut self) -> Result<(), Overflow> {
        let line = std::mem::take(&mut self.line);
        let first = std::mem::take(&mut self.first_line);
        let counted = match line.strip_prefix(UTF8_BOM) {
            Some(rest) if first => rest,
            _ => &line,
        };
        if counted.is_empty() {
            self.data_bytes = None;
        } else if let Some(value) = data_value(counted) {
            let joined = match self.data_bytes {
                Some(bytes) => bytes + 1 + value.len(),
                None => value.len(),
            };
            if joined > self.limit.get() {
                return Err(Overflow::DataTooLarge);
            }
            self.data_bytes = Some(joined);
        }
        let mut line = String::from_utf8_lossy(&line).into_owned();
        line.push('\n');
        self.lines.push_back(line);
        Ok(())
    }
}

const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";

fn data_value(line: &[u8]) -> Option<&[u8]> {
    let rest = line.strip_prefix(b"data")?;
    if rest.is_empty() {
        return Some(b"");
    }
    let value = rest.strip_prefix(b":")?;
    Some(value.strip_prefix(b" ").unwrap_or(value))
}

impl<S, E> Stream for BoundedLines<S>
where
    S: Stream<Item = Result<Vec<u8>, E>> + Unpin,
{
    type Item = Result<String, Overflow>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(line) = self.lines.pop_front() {
                return Poll::Ready(Some(Ok(line)));
            }
            if self.ended {
                return Poll::Ready(None);
            }
            if let Some(overflow) = self.failed.take() {
                self.ended = true;
                return Poll::Ready(Some(Err(overflow)));
            }
            match Pin::new(&mut self.chunks).poll_next(context) {
                Poll::Ready(Some(Ok(chunk))) => {
                    if let Err(overflow) = self.push(&chunk) {
                        self.failed = Some(overflow);
                    }
                }
                Poll::Ready(Some(Err(_)) | None) => {
                    self.ended = true;
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

pub struct Events<S>(EventStream<BoundedLines<S>>);

impl<S, E> Events<S>
where
    S: Stream<Item = Result<Vec<u8>, E>> + Unpin,
{
    pub fn new(chunks: S, limit: EventLimit) -> Events<S> {
        Events(EventStream::new(BoundedLines::new(chunks, limit)))
    }

    pub async fn next(&mut self) -> Result<String, End> {
        match poll_fn(|context| Pin::new(&mut self.0).poll_next(context)).await {
            Some(Ok(event)) => Ok(event.data),
            Some(Err(EventStreamError::Transport(overflow))) => Err(End::Overflow(overflow)),
            Some(Err(_)) | None => Err(End::Closed),
        }
    }
}

pub struct Chunks(reqwest::Body);

impl Chunks {
    pub fn new(response: reqwest::Response) -> Chunks {
        Chunks(response.into())
    }
}

impl Stream for Chunks {
    type Item = Result<Vec<u8>, reqwest::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match Pin::new(&mut self.0).poll_frame(context) {
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        return Poll::Ready(Some(Ok(data.to_vec())));
                    }
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use super::*;

    struct Given(std::vec::IntoIter<Vec<u8>>);

    impl Stream for Given {
        type Item = Result<Vec<u8>, Infallible>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.0.next().map(Ok))
        }
    }

    fn read(chunks: Vec<Vec<u8>>, limit: usize) -> (Vec<String>, End) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut events = Events::new(Given(chunks.into_iter()), EventLimit::new(limit));
            let mut data = Vec::new();
            loop {
                match events.next().await {
                    Ok(event) => data.push(event),
                    Err(end) => return (data, end),
                }
            }
        })
    }

    fn event(data: &str) -> Vec<u8> {
        format!("data: {data}\n\n").into_bytes()
    }

    #[test]
    fn an_event_at_the_limit_is_read_and_one_byte_more_closes_the_stream_unread() {
        let at_limit = "x".repeat(EVENT_MAX_BYTES);
        let (data, end) = read(vec![event(&at_limit), event("next")], EVENT_MAX_BYTES);
        assert_eq!(data, [at_limit.as_str(), "next"]);
        assert!(matches!(end, End::Closed));

        let over = "x".repeat(EVENT_MAX_BYTES + 1);
        let mut one_chunk = event("before");
        one_chunk.extend(event(&over));
        one_chunk.extend(event("after"));
        let (data, end) = read(vec![one_chunk], EVENT_MAX_BYTES);
        assert_eq!(data, ["before"]);
        assert!(
            matches!(end, End::Overflow(Overflow::LineTooLong)),
            "{end:?}"
        );
    }

    #[test]
    fn data_lines_count_joined_by_line_feeds_and_are_bounded_across_chunks() {
        let joined = format!(
            "data: {}\r\ndata:{}\r\n\r\n",
            "a".repeat(32_767),
            "b".repeat(32_768)
        );
        let (data, _) = read(vec![joined.into_bytes()], EVENT_MAX_BYTES);
        assert_eq!(data[0].len(), EVENT_MAX_BYTES);

        let over = format!(
            "data: {}\rdata: {}\r\r",
            "a".repeat(32_768),
            "b".repeat(32_768)
        );
        let (data, end) = read(vec![over.into_bytes()], EVENT_MAX_BYTES);
        assert!(data.is_empty());
        assert!(
            matches!(end, End::Overflow(Overflow::DataTooLarge)),
            "{end:?}"
        );

        let mut chunks: Vec<Vec<u8>> = format!("data: {}", "c".repeat(EVENT_MAX_BYTES))
            .into_bytes()
            .chunks(1_000)
            .map(<[u8]>::to_vec)
            .collect();
        chunks.push(b"\r".to_vec());
        chunks.push(b"\n\n".to_vec());
        chunks.push(format!(": {}\n", "d".repeat(EVENT_MAX_BYTES + 5)).into_bytes());
        let (data, end) = read(chunks, EVENT_MAX_BYTES);
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].len(), EVENT_MAX_BYTES);
        assert!(
            matches!(end, End::Overflow(Overflow::LineTooLong)),
            "{end:?}"
        );
    }

    #[test]
    fn event_and_id_fields_and_comments_carry_nothing_a_raised_limit_applies_and_invalid_utf8_is_replaced()
     {
        let (data, _) = read(
            vec![b": hello\nevent: other\nid: 7\ndata: {\"a\":1}\n\n".to_vec()],
            EVENT_MAX_BYTES,
        );
        assert_eq!(data, [r#"{"a":1}"#]);

        let raised = "y".repeat(EVENT_MAX_BYTES * 2);
        let (data, _) = read(vec![event(&raised)], EVENT_MAX_BYTES * 2);
        assert_eq!(data, [raised.as_str()]);

        let (data, _) = read(
            vec![b"data: a\xffb\n\n".to_vec(), event("next")],
            EVENT_MAX_BYTES,
        );
        assert_eq!(data, ["a\u{fffd}b", "next"]);
    }
}

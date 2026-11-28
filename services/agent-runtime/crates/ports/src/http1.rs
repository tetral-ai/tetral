use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};

#[derive(Debug, thiserror::Error)]
pub enum ExchangeError {
    #[error("the HTTP exchange failed: {0}")]
    Http(#[from] hyper::Error),
    #[error("the HTTP answer is larger than {0} bytes")]
    TooLarge(usize),
    #[error("the HTTP answer body could not be read")]
    Body,
}

pub struct Answer {
    pub status: StatusCode,
    pub body: Bytes,
}

pub async fn exchange<S>(
    stream: S,
    request: Request<Full<Bytes>>,
    body_limit: usize,
) -> Result<Answer, ExchangeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    let work = async move {
        let response: Response<hyper::body::Incoming> = sender.send_request(request).await?;
        let status = response.status();
        let body = Limited::new(response.into_body(), body_limit)
            .collect()
            .await
            .map_err(
                |error| match error.downcast::<http_body_util::LengthLimitError>() {
                    Ok(_) => ExchangeError::TooLarge(body_limit),
                    Err(_) => ExchangeError::Body,
                },
            )?
            .to_bytes();
        Ok(Answer { status, body })
    };
    let (answer, _) = tokio::join!(work, connection);
    answer
}

use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use protocol::drive_transfer::{
    CommitChange, CommitResponse, ListChangesResponse, ListFilesResponse, UploadContentResponse,
};
use protocol::errors::ErrorBody;
use protocol::field::Sha256;
use protocol::id::Id;
use protocol::path::DrivePath;
use tokio::sync::watch;

pub const SCALE_BYTES: u64 = 65_536;
pub const TOTAL_PER_SCALE: std::time::Duration = std::time::Duration::from_secs(10);

pub fn total(request_bytes: u64) -> std::time::Duration {
    let shares = request_bytes.div_ceil(SCALE_BYTES).max(1);
    TOTAL_PER_SCALE * u32::try_from(shares).unwrap_or(u32::MAX)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    pub connection_id: Id,
    pub binding_id: Id,
}

pub type BindingWatch = watch::Receiver<Option<Binding>>;

pub struct Request<B> {
    pub drive_id: Id,
    pub binding: BindingWatch,
    pub traceparent: Option<String>,
    pub body: B,
}

#[derive(Debug, Clone)]
pub struct ListFiles {
    pub after_path: Option<DrivePath>,
}

#[derive(Debug, Clone)]
pub struct ListChanges {
    pub after_seq: i64,
    pub after_index: Option<i64>,
}

pub struct Upload {
    pub sha256: Sha256,
    pub content: Content,
    pub rate_limited: Option<Arc<dyn Fn() + Send + Sync>>,
}

#[derive(Debug, Clone)]
pub enum Content {
    Bytes(Bytes),
    File { path: PathBuf, size: u64 },
}

impl Content {
    pub fn size(&self) -> u64 {
        match self {
            Content::Bytes(bytes) => bytes.len() as u64,
            Content::File { size, .. } => *size,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Commit {
    pub changes: Vec<CommitChange>,
}

#[derive(Debug, Clone)]
pub struct Download {
    pub sha256: Sha256,
    pub size: u64,
}

pub trait ContentSink: Send {
    fn received(&self) -> u64;
    fn restart(&mut self) -> io::Result<()>;
    fn append(&mut self, bytes: &[u8]) -> io::Result<()>;
}

#[derive(Debug)]
pub enum Ended {
    Rebind(Option<Binding>),
    ReRead,
    CursorExpired,
    Decision(ErrorBody),
    Permanent { status: u16, code: &'static str },
    Invalid { status: u16, case: &'static str },
    Sink(io::Error),
    Unreadable(io::Error),
}

pub type Transfer<'a, T> = Pin<Box<dyn Future<Output = Result<T, Ended>> + Send + 'a>>;

pub trait DriveTransfer: Send + Sync {
    fn list_files(&self, request: Request<ListFiles>) -> Transfer<'_, ListFilesResponse>;
    fn list_changes(&self, request: Request<ListChanges>) -> Transfer<'_, ListChangesResponse>;
    fn upload_content(&self, request: Request<Upload>) -> Transfer<'_, UploadContentResponse>;
    fn commit(&self, request: Request<Commit>) -> Transfer<'_, CommitResponse>;
    fn download_content<'a>(
        &'a self,
        request: Request<Download>,
        sink: &'a mut dyn ContentSink,
    ) -> Transfer<'a, ()>;
}

pub mod answer {
    use protocol::DecodeError;
    use protocol::connection::QueryProtocolVersion;
    use protocol::drive_transfer::{
        CommitChange, CommitRequest, CommitResponse, ContentPathParams, Decimal, ListChangesQuery,
        ListChangesResponse, ListFilesQuery, ListFilesResponse, UploadContentRequestHeaders,
        UploadContentResponse, UploadRequest,
    };
    use protocol::field::{Fixed, List, Sha256};
    use protocol::id::Id;
    use protocol::tool::ProtocolVersion;

    use super::{Binding, ListChanges, ListFiles};

    pub fn list_files(
        held: &Binding,
        request: &ListFiles,
        bytes: &[u8],
    ) -> Result<ListFilesResponse, DecodeError> {
        let query = ListFilesQuery {
            protocol_version: QueryProtocolVersion::default(),
            connection_id: held.connection_id.clone(),
            binding_id: held.binding_id.clone(),
            after_path: request
                .after_path
                .as_ref()
                .map(|path| path.as_str().to_owned()),
        };
        protocol::decode_answer(bytes, &query)
    }

    pub fn list_changes(
        held: &Binding,
        request: &ListChanges,
        bytes: &[u8],
    ) -> Option<Result<ListChangesResponse, DecodeError>> {
        let decimal = |value: i64| Decimal::new(value.to_string()).ok();
        let after_index = match request.after_index {
            Some(index) => Some(decimal(index)?),
            None => None,
        };
        let query = ListChangesQuery {
            protocol_version: QueryProtocolVersion::default(),
            connection_id: held.connection_id.clone(),
            binding_id: held.binding_id.clone(),
            after_seq: decimal(request.after_seq)?,
            after_index,
        };
        Some(protocol::decode_answer(bytes, &query))
    }

    pub fn upload(
        drive_id: &Id,
        sha256: &Sha256,
        size: u64,
        bytes: &[u8],
    ) -> Result<UploadContentResponse, DecodeError> {
        let path = ContentPathParams {
            drive_id: drive_id.clone(),
            sha256: sha256.clone(),
        };
        let headers = UploadContentRequestHeaders {
            content_type: Fixed::default(),
            content_length: Decimal::new(size.to_string()).expect("a size is a decimal"),
        };
        protocol::decode_answer(
            bytes,
            &UploadRequest {
                path: &path,
                headers: &headers,
            },
        )
    }

    pub fn commit_request(held: &Binding, changes: &[CommitChange]) -> CommitRequest {
        CommitRequest {
            protocol_version: ProtocolVersion::default(),
            connection_id: held.connection_id.clone(),
            binding_id: held.binding_id.clone(),
            changes: List(changes.to_vec()),
        }
    }

    pub fn commit(sent: &CommitRequest, bytes: &[u8]) -> Result<CommitResponse, DecodeError> {
        protocol::decode_answer(bytes, sent)
    }
}

#[cfg(any(test, feature = "test-seams"))]
mod checked;
#[cfg(any(test, feature = "test-seams"))]
pub use checked::Checked;

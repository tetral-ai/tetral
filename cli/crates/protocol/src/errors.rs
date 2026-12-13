use serde::{Deserialize, Serialize};

use crate::connection::{CONNECTION_KEY_PREFIX, MESSAGE_MAX_BYTES};
use crate::drive_transfer;
use crate::field::{self, Bounded, Sha256, Unique};
use crate::{DecodeError, Message, Received, decode, rule};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidMessage,
    ContentHashMismatch,
    CredentialInvalid,
    CredentialExpired,
    CredentialRevoked,
    InstanceUnavailable,
    CliUpgradeRequired,
    DriveAccessDenied,
    NotFound,
    ContentNotFound,
    ConnectionConflict,
    PreviousConnectionActive,
    StaleConnection,
    StaleBinding,
    ContentMissing,
    MessageConflict,
    UnknownInstruction,
    DriveCursorExpired,
    RequestTooLarge,
    FileTooLarge,
    RangeNotSatisfiable,
    RateLimited,
}

impl ErrorCode {
    pub const fn status(self) -> u16 {
        use ErrorCode::*;
        match self {
            InvalidMessage | ContentHashMismatch => 400,
            CredentialInvalid | CredentialExpired | CredentialRevoked => 401,
            InstanceUnavailable | CliUpgradeRequired | DriveAccessDenied => 403,
            NotFound | ContentNotFound => 404,
            ConnectionConflict
            | PreviousConnectionActive
            | StaleConnection
            | StaleBinding
            | ContentMissing
            | MessageConflict
            | UnknownInstruction => 409,
            DriveCursorExpired => 410,
            RequestTooLarge | FileTooLarge => 413,
            RangeNotSatisfiable => 416,
            RateLimited => 429,
        }
    }

    pub const fn as_str(self) -> &'static str {
        use ErrorCode::*;
        match self {
            InvalidMessage => "invalid_message",
            ContentHashMismatch => "content_hash_mismatch",
            CredentialInvalid => "credential_invalid",
            CredentialExpired => "credential_expired",
            CredentialRevoked => "credential_revoked",
            InstanceUnavailable => "instance_unavailable",
            CliUpgradeRequired => "cli_upgrade_required",
            DriveAccessDenied => "drive_access_denied",
            NotFound => "not_found",
            ContentNotFound => "content_not_found",
            ConnectionConflict => "connection_conflict",
            PreviousConnectionActive => "previous_connection_active",
            StaleConnection => "stale_connection",
            StaleBinding => "stale_binding",
            ContentMissing => "content_missing",
            MessageConflict => "message_conflict",
            UnknownInstruction => "unknown_instruction",
            DriveCursorExpired => "drive_cursor_expired",
            RequestTooLarge => "request_too_large",
            FileTooLarge => "file_too_large",
            RangeNotSatisfiable => "range_not_satisfiable",
            RateLimited => "rate_limited",
        }
    }
}

pub const MISSING_CONTENT_MAX: usize = drive_transfer::limits::COMMIT_MAX_CHANGES;

pub const RETRY_AFTER_MAX_MS: i64 = 45_000;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ErrorBody {
    pub code: ErrorCode,
    pub message: String,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub retry_after_ms: Option<Bounded<0, RETRY_AFTER_MAX_MS>>,
    #[serde(
        default,
        deserialize_with = "field::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub missing_sha256: Option<Unique<Sha256, 1, MISSING_CONTENT_MAX>>,
}

impl ErrorBody {
    fn check(&self) -> Result<(), DecodeError> {
        rule(
            self.retry_after_ms.is_some() == (self.code == ErrorCode::PreviousConnectionActive),
            "retry_after_ms exactly with previous_connection_active",
        )?;
        rule(
            self.missing_sha256.is_some() == (self.code == ErrorCode::ContentMissing),
            "missing_sha256 exactly with content_missing",
        )?;
        rule(
            !self.message.contains(CONNECTION_KEY_PREFIX),
            "error message holds a connection key",
        )
    }
}

impl Message for ErrorBody {
    const MAX_BYTES: usize = MESSAGE_MAX_BYTES;

    fn check(&self, _received: &Received<'_>) -> Result<(), DecodeError> {
        ErrorBody::check(self)
    }
}

pub fn decode_client_error(status: u16, input: &[u8]) -> Result<ErrorBody, DecodeError> {
    let body: ErrorBody = decode(input)?;
    rule(
        body.code.status() == status,
        "error code not sent with this status",
    )?;
    Ok(body)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct DriveTransferErrorBody(pub ErrorBody);

impl Message for DriveTransferErrorBody {
    const MAX_BYTES: usize = drive_transfer::limits::COMMIT_RESPONSE_MAX_JSON_BYTES;

    fn check(&self, _received: &Received<'_>) -> Result<(), DecodeError> {
        self.0.check()
    }
}

pub fn decode_drive_transfer_error(
    endpoint: DriveTransferEndpoint,
    status: u16,
    input: &[u8],
) -> Result<ErrorBody, DecodeError> {
    let DriveTransferErrorBody(body) = decode(input)?;
    rule(
        body.code.status() == status && endpoint.spec().errors.contains(&body.code),
        "error code not sent by this endpoint with this status",
    )?;
    Ok(body)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DriveTransferEndpoint {
    ListFiles,
    ListChanges,
    UploadContent,
    Commit,
    DownloadContent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndpointSpec {
    pub method: &'static str,
    pub path: &'static str,
    pub errors: &'static [ErrorCode],
}

impl DriveTransferEndpoint {
    pub const ALL: [DriveTransferEndpoint; 5] = [
        DriveTransferEndpoint::ListFiles,
        DriveTransferEndpoint::ListChanges,
        DriveTransferEndpoint::UploadContent,
        DriveTransferEndpoint::Commit,
        DriveTransferEndpoint::DownloadContent,
    ];

    pub const fn spec(self) -> EndpointSpec {
        use ErrorCode::*;
        const ACCESS: [ErrorCode; 8] = [
            InvalidMessage,
            CredentialExpired,
            CredentialInvalid,
            CredentialRevoked,
            DriveAccessDenied,
            InstanceUnavailable,
            StaleBinding,
            StaleConnection,
        ];
        match self {
            DriveTransferEndpoint::ListFiles => EndpointSpec {
                method: "GET",
                path: "/v1/client/drives/{drive_id}/files",
                errors: &ACCESS,
            },
            DriveTransferEndpoint::ListChanges => EndpointSpec {
                method: "GET",
                path: "/v1/client/drives/{drive_id}/changes",
                errors: &[
                    InvalidMessage,
                    CredentialExpired,
                    CredentialInvalid,
                    CredentialRevoked,
                    DriveAccessDenied,
                    InstanceUnavailable,
                    StaleBinding,
                    StaleConnection,
                    DriveCursorExpired,
                ],
            },
            DriveTransferEndpoint::UploadContent => EndpointSpec {
                method: "PUT",
                path: "/v1/client/drives/{drive_id}/content/{sha256}",
                errors: &[
                    ContentHashMismatch,
                    InvalidMessage,
                    CredentialExpired,
                    CredentialInvalid,
                    CredentialRevoked,
                    DriveAccessDenied,
                    InstanceUnavailable,
                    StaleBinding,
                    StaleConnection,
                    FileTooLarge,
                    RateLimited,
                ],
            },
            DriveTransferEndpoint::Commit => EndpointSpec {
                method: "POST",
                path: "/v1/client/drives/{drive_id}/commits",
                errors: &[
                    InvalidMessage,
                    CredentialExpired,
                    CredentialInvalid,
                    CredentialRevoked,
                    DriveAccessDenied,
                    InstanceUnavailable,
                    ContentMissing,
                    StaleBinding,
                    StaleConnection,
                    RequestTooLarge,
                ],
            },
            DriveTransferEndpoint::DownloadContent => EndpointSpec {
                method: "GET",
                path: "/v1/client/drives/{drive_id}/content/{sha256}",
                errors: &[
                    InvalidMessage,
                    CredentialExpired,
                    CredentialInvalid,
                    CredentialRevoked,
                    DriveAccessDenied,
                    InstanceUnavailable,
                    ContentNotFound,
                    StaleBinding,
                    StaleConnection,
                    RangeNotSatisfiable,
                ],
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_code_reads_as_the_name_it_is_written_with() {
        use ErrorCode::*;
        for code in [
            InvalidMessage,
            ContentHashMismatch,
            CredentialInvalid,
            CredentialExpired,
            CredentialRevoked,
            InstanceUnavailable,
            CliUpgradeRequired,
            DriveAccessDenied,
            NotFound,
            ContentNotFound,
            ConnectionConflict,
            PreviousConnectionActive,
            StaleConnection,
            StaleBinding,
            ContentMissing,
            MessageConflict,
            UnknownInstruction,
            DriveCursorExpired,
            RequestTooLarge,
            FileTooLarge,
            RangeNotSatisfiable,
            RateLimited,
        ] {
            assert_eq!(serde_json::to_value(code).unwrap(), code.as_str());
        }
    }
}

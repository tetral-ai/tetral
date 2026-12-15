use std::time::Duration;

use protocol::bootstrap::{Bootstrap, BootstrapKey, ServerUrl};
use protocol::connection::{CredentialRequest, CredentialResponse};
use protocol::id::Id;
use protocol::tool::ProtocolVersion;
use state::files::IoFailure;
use state::paths::StateRoot;

use crate::backoff::Backoff;
use crate::owner::Credential;
use crate::ready;

pub(crate) const CREDENTIAL_PATH: &str = "/v1/client/credential";

pub(crate) const INVALID_RESPONSE: &str = "invalid_response";

pub(crate) enum Renewal {
    Fetching {
        credential_id: Id,
        body: Vec<u8>,
        backoff: Backoff,
        retry_at: Option<Duration>,
    },
    Persisting {
        credential: Credential,
        tag: u64,
    },
    Switching {
        credential: Credential,
    },
}

impl Renewal {
    pub(crate) fn credential_id(&self) -> &Id {
        match self {
            Renewal::Fetching { credential_id, .. } => credential_id,
            Renewal::Persisting { credential, .. } | Renewal::Switching { credential } => {
                &credential.credential_id
            }
        }
    }
}

pub(crate) fn request(connection: &Id, message_id: &Id, credential_id: &Id) -> Option<Vec<u8>> {
    let request = CredentialRequest {
        protocol_version: ProtocolVersion::default(),
        connection_id: connection.clone(),
        message_id: message_id.clone(),
        credential_id: credential_id.clone(),
    };
    ready::checked(&request, connection, message_id)
}

pub(crate) fn fetched(body: &[u8], requested: &Id) -> Result<Credential, &'static str> {
    let response: CredentialResponse = protocol::decode(body)
        .map_err(|_| "the answer does not match the credential answer's schema")?;
    if response.credential_id != *requested {
        return Err("the answer names another credential than the one fetched");
    }
    Ok(Credential {
        credential_id: response.credential_id,
        key: BootstrapKey::from(&response.connection_key),
        expires_at: response.expires_at,
    })
}

pub(crate) fn rejected(credential_id: &Id, code: &'static str) {
    observe::warn!(
        "credential.renewal_rejected",
        credential.id = observe::Id(credential_id.as_str()),
        error.code = observe::Code(code)
    );
}

pub(crate) fn answer_refused(credential_id: &Id, check: &'static str) {
    observe::warn!(
        "credential.renewal_rejected",
        credential.id = observe::Id(credential_id.as_str()),
        error.code = observe::Code(INVALID_RESPONSE),
        error.message = observe::Cause::system(check)
    );
}

pub(crate) fn persist(
    root: &StateRoot,
    server_url: &str,
    instance_id: &Id,
    credential: &Credential,
) -> Result<(), IoFailure> {
    let bootstrap = Bootstrap {
        server_url: ServerUrl::new(server_url).expect("the server URL came from the bootstrap"),
        instance_id: instance_id.clone(),
        credential_id: credential.credential_id.clone(),
        connection_key: credential.key.clone(),
        expires_at: credential.expires_at.clone(),
    };
    state::credentials::replace(root, &bootstrap.encode()).inspect_err(|failure| {
        observe::error!(
            "credential.renewal_not_saved",
            credential.id = observe::Id(credential.credential_id.as_str()),
            error.code = observe::Code("credential_not_saved"),
            error.message = observe::Cause::system(&failure.to_string())
        );
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(text: &str) -> Id {
        Id::new(text).unwrap()
    }

    #[test]
    fn only_an_answer_that_passes_the_schema_and_names_the_requested_credential_is_taken() {
        let answer = |credential: &str, key: &str| {
            serde_json::to_vec(&serde_json::json!({
                "credential_id": credential,
                "connection_key": key,
                "expires_at": "2099-01-01T00:00:00Z",
            }))
            .unwrap()
        };
        let taken = fetched(&answer("cred_b", "tetral_ck_b"), &id("cred_b")).unwrap();
        assert_eq!(
            (taken.credential_id.as_str(), taken.key.expose()),
            ("cred_b", "tetral_ck_b")
        );
        let schema = Some("the answer does not match the credential answer's schema");
        assert_eq!(
            fetched(&answer("cred_c", "tetral_ck_b"), &id("cred_b")).err(),
            Some("the answer names another credential than the one fetched")
        );
        assert_eq!(
            fetched(&answer("cred_b", "ck_b"), &id("cred_b")).err(),
            schema
        );
        assert_eq!(fetched(b"{}", &id("cred_b")).err(), schema);
    }
}

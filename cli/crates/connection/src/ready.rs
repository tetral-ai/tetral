use std::time::Duration;

use observe::{STARTUP, StartupPhases};
use protocol::connection::{
    Arch, Capabilities, GrantAcknowledgement, LostChange, Os, Ready, STARTUP_PHASE_MAX_MS, SemVer,
    Startup, StartupPhaseMs,
};
use protocol::id::Id;
use protocol::tool::ProtocolVersion;
use protocol::{DecodeError, Message, decode, encode};

#[cfg(target_os = "linux")]
const OS: Os = Os::Linux;
#[cfg(target_os = "macos")]
const OS: Os = Os::Macos;

#[cfg(target_arch = "x86_64")]
const ARCH: Arch = Arch::X86_64;
#[cfg(target_arch = "aarch64")]
const ARCH: Arch = Arch::Aarch64;

#[derive(Debug, Clone)]
pub struct ReadyFields {
    pub cli_version: SemVer,
    pub capabilities: Capabilities,
}

pub fn ready(
    fields: &ReadyFields,
    connection: &Id,
    message_id: Id,
    first_send: Duration,
    kept: &[LostChange],
) -> Ready {
    let startup = STARTUP
        .accepted_phases()
        .is_none()
        .then(|| startup(STARTUP.phases(first_send)));
    let mut ready = Ready {
        protocol_version: ProtocolVersion::default(),
        connection_id: connection.clone(),
        message_id,
        os: OS,
        arch: ARCH,
        cli_version: fields.cli_version.clone(),
        capabilities: fields.capabilities.clone(),
        lost_changes: None,
        startup,
    };
    if !kept.is_empty() {
        ready.lost_changes = drive::lost_changes::fit(kept, |lost_changes| {
            encode(&Ready {
                lost_changes: lost_changes.cloned(),
                ..ready.clone()
            })
            .len()
        });
    }
    ready
}

fn startup(phases: StartupPhases) -> Startup {
    let phase = |ms: observe::Ms| {
        let held = i64::try_from(ms.as_u64())
            .unwrap_or(STARTUP_PHASE_MAX_MS)
            .min(STARTUP_PHASE_MAX_MS);
        StartupPhaseMs::new(held).expect("a phase is held to its bounds")
    };
    Startup {
        config_ms: phase(phases.config),
        connect_ms: phase(phases.connect),
        ready_ms: phase(phases.ready),
    }
}

pub fn checked<M: Message>(message: &M, connection: &Id, message_id: &Id) -> Option<Vec<u8>> {
    let body = encode(message);
    match decode::<M>(&body) {
        Ok(_) => Some(body),
        Err(error) => {
            sender_check_failed(connection, message_id, &error);
            None
        }
    }
}

pub(crate) fn sender_check_failed(connection: &Id, message_id: &Id, error: &DecodeError) {
    let cause = match error {
        DecodeError::Shape(_) => "the message does not match its schema".to_owned(),
        other => other.to_string(),
    };
    observe::error!(
        "protocol.sender_check_failed",
        connection.id = observe::Id(connection.as_str()),
        message.id = observe::Id(message_id.as_str()),
        error.code = observe::Code("sender_check_failed"),
        error.message = observe::Cause::system(&cause)
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ungranted {
    Invalid,
    Expired,
}

pub fn grant(
    body: &[u8],
    connection: &Id,
    message_id: &Id,
    first_send: Duration,
    now: Duration,
) -> Result<Duration, Ungranted> {
    let ack: GrantAcknowledgement = decode(body).map_err(|_| Ungranted::Invalid)?;
    if ack.connection_id != *connection || ack.message_id != *message_id {
        return Err(Ungranted::Invalid);
    }
    let valid_for = Duration::from_millis(ack.valid_for_ms.get().unsigned_abs());
    let deadline = first_send + valid_for;
    if deadline > now {
        Ok(deadline)
    } else {
        Err(Ungranted::Expired)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(text: &str) -> Id {
        Id::new(text).unwrap()
    }

    fn ack(connection: &str, message: &str, valid_for_ms: i64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "connection_id": connection,
            "message_id": message,
            "accepted": true,
            "valid_for_ms": valid_for_ms,
        }))
        .unwrap()
    }

    #[test]
    fn an_ack_grants_from_the_first_send_only_for_its_message_and_before_the_deadline() {
        let connection = id("conn_a");
        let message = id("c1");
        let sent = Duration::from_secs(100);
        let grant_at = |body: &[u8], now: u64| {
            grant(body, &connection, &message, sent, Duration::from_secs(now))
        };
        assert_eq!(
            grant_at(&ack("conn_a", "c1", 45_000), 130),
            Ok(Duration::from_secs(145))
        );
        assert_eq!(
            grant_at(&ack("conn_a", "c1", 45_000), 145),
            Err(Ungranted::Expired)
        );
        assert_eq!(
            grant_at(&ack("conn_b", "c1", 45_000), 101),
            Err(Ungranted::Invalid)
        );
        assert_eq!(
            grant_at(&ack("conn_a", "c2", 45_000), 101),
            Err(Ungranted::Invalid)
        );
        assert_eq!(
            grant_at(&ack("conn_a", "c1", 45_001), 101),
            Err(Ungranted::Invalid)
        );
        assert_eq!(
            grant_at(&ack("conn_a", "c1", 0), 100),
            Err(Ungranted::Invalid)
        );
    }

    #[test]
    fn a_ready_carries_the_kept_entries_that_fit_with_its_other_fields() {
        let kept: Vec<LostChange> = ["a", "b", "c", "d"]
            .into_iter()
            .map(|request| {
                let repeat = if request == "d" { 1 } else { 30_000 };
                serde_json::from_value(serde_json::json!({
                    "request_message_id": request.repeat(repeat),
                    "drive_id": "drive_a",
                    "paths": ["f.txt"],
                    "paths_total": 1,
                }))
                .unwrap()
            })
            .collect();
        let fields = ReadyFields {
            cli_version: serde_json::from_value(serde_json::json!("0.1.0")).unwrap(),
            capabilities: serde_json::from_value(
                serde_json::json!({"session_preparation": true, "drives": {"mount": false}}),
            )
            .unwrap(),
        };
        let built = ready(&fields, &id("conn_a"), id("c1"), Duration::ZERO, &kept);
        let body = checked(&built, &id("conn_a"), &id("c1")).expect("a valid ready");
        assert!(body.len() <= 65_536, "{}", body.len());
        let lost_changes = built.lost_changes.expect("kept entries");
        assert_eq!(&lost_changes[..], &kept[..2]);
    }

    #[test]
    fn a_schema_refusal_of_its_own_message_is_recorded_by_kind_without_its_text() {
        use tracing_subscriber::layer::SubscriberExt;
        let log = tempfile::NamedTempFile::new().unwrap();
        let sinks = std::sync::Arc::new(observe::Sinks::new(
            observe::Sink::spawn_stderr(Box::new(log.reopen().unwrap()), observe::registry()),
            observe::FlushClock {
                now: state::seams::now,
                recheck: Duration::from_millis(1),
            },
        ));
        let _records = tracing::subscriber::set_default(tracing_subscriber::registry().with(
            observe::RecordLayer::new(observe::Level::Warn, sinks.clone()),
        ));
        for (error, cause) in [
            (
                DecodeError::Shape("invalid type at content: \"SESSION-CONTENT\"".into()),
                "the message does not match its schema".to_owned(),
            ),
            (
                DecodeError::Rule("a ready names its own connection"),
                DecodeError::Rule("a ready names its own connection").to_string(),
            ),
        ] {
            sender_check_failed(&id("conn_a"), &id("c1"), &error);
            sinks.flush(Duration::from_secs(2));
            let text = std::fs::read_to_string(log.path()).unwrap();
            let record: serde_json::Value =
                serde_json::from_str(text.lines().last().unwrap()).unwrap();
            assert_eq!(
                (&record["event"], &record["error.message"]),
                (
                    &serde_json::json!("protocol.sender_check_failed"),
                    &serde_json::json!(cause)
                ),
                "{record}"
            );
            assert!(!text.contains("SESSION-CONTENT"), "{text}");
        }
    }
}

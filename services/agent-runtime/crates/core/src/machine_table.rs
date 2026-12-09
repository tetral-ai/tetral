use serde::Deserialize;
use serde_json::Value;

use crate::ids::{ComputerId, DriveId};

#[derive(Clone, Debug, PartialEq)]
pub struct MachineRow {
    pub computer_id: ComputerId,
    pub kind: MachineKind,
    pub working_directory: String,
    pub networking: Option<Value>,
    pub drive_exclude: Vec<DriveExclude>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineKind {
    EphemeralSandbox,
    PersistentMachine,
    PersistentContainer,
}

impl MachineKind {
    pub fn sandboxes_commands(self) -> bool {
        self == MachineKind::PersistentMachine
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriveExclude {
    pub drive_id: DriveId,
    pub paths: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("machine table does not parse")]
pub struct MachineTableParseFailure;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireRow {
    computer_id: String,
    kind: String,
    isolation: String,
    working_directory: String,
    #[serde(default)]
    networking: Option<Value>,
    drive_exclude: Vec<WireDriveExclude>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireDriveExclude {
    drive_id: String,
    paths: Vec<String>,
}

fn networking_type(networking: &Value) -> Option<&str> {
    networking.get("type").and_then(Value::as_str)
}

impl MachineRow {
    pub fn networking_type(&self) -> &str {
        self.networking
            .as_ref()
            .and_then(networking_type)
            .unwrap_or_default()
    }
}

pub fn parse_machine_table(text: &str) -> Result<Vec<MachineRow>, MachineTableParseFailure> {
    let rows: Vec<WireRow> = serde_json::from_str(text).map_err(|_| MachineTableParseFailure)?;
    rows.into_iter().map(machine_row).collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineChange {
    Added,
    Removed,
    Replaced,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MachineMessage {
    pub change: MachineChange,
    pub row: MachineRow,
}

#[derive(Deserialize)]
struct WireMessage {
    change: String,
    row: WireRow,
}

impl MachineChange {
    fn of_name(name: &str) -> Option<MachineChange> {
        match name {
            "added" => Some(MachineChange::Added),
            "removed" => Some(MachineChange::Removed),
            "replaced" => Some(MachineChange::Replaced),
            _ => None,
        }
    }

    pub fn of_payload(payload: &str) -> Option<MachineChange> {
        #[derive(Deserialize)]
        struct Change {
            change: String,
        }
        serde_json::from_str::<Change>(payload)
            .ok()
            .and_then(|wire| MachineChange::of_name(&wire.change))
    }
}

pub fn parse_machine_message(payload: &str) -> Result<MachineMessage, MachineTableParseFailure> {
    let wire: WireMessage = serde_json::from_str(payload).map_err(|_| MachineTableParseFailure)?;
    Ok(MachineMessage {
        change: MachineChange::of_name(&wire.change).ok_or(MachineTableParseFailure)?,
        row: machine_row(wire.row)?,
    })
}

pub fn apply_machine_message(table: &[MachineRow], message: &MachineMessage) -> Vec<MachineRow> {
    let others = table
        .iter()
        .filter(|row| row.computer_id != message.row.computer_id)
        .cloned();
    match message.change {
        MachineChange::Added => others.chain([message.row.clone()]).collect(),
        MachineChange::Removed => others.collect(),
        MachineChange::Replaced => table.to_vec(),
    }
}

fn machine_row(row: WireRow) -> Result<MachineRow, MachineTableParseFailure> {
    let networking = row.networking.as_ref().map(networking_type);
    let kind = match (row.kind.as_str(), row.isolation.as_str(), networking) {
        ("ephemeral", "permissive", Some(Some(_))) => MachineKind::EphemeralSandbox,
        ("persistent", "sandboxed", Some(Some(_))) => MachineKind::PersistentMachine,
        ("persistent", "permissive", None) => MachineKind::PersistentContainer,
        _ => return Err(MachineTableParseFailure),
    };
    Ok(MachineRow {
        computer_id: ComputerId(row.computer_id),
        kind,
        working_directory: row.working_directory,
        networking: row.networking,
        drive_exclude: row
            .drive_exclude
            .into_iter()
            .map(|exclude| DriveExclude {
                drive_id: DriveId(exclude.drive_id),
                paths: exclude.paths,
            })
            .collect(),
    })
}

use serde::Deserialize;
use serde_json::Value;

use crate::ids::{ComputerId, DriveId};

#[derive(Clone, Debug, PartialEq)]
pub struct MachineRow {
    pub computer_id: ComputerId,
    pub kind: MachineKind,
    pub working_directory: String,
    pub networking: Value,
    pub repositories: Vec<Repository>,
    pub drive_exclude: Vec<DriveExclude>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineKind {
    Cloud,
    User,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Repository {
    pub url: String,
    pub path: String,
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
    working_directory: String,
    networking: Value,
    repositories: Vec<WireRepository>,
    drive_exclude: Vec<WireDriveExclude>,
}

#[derive(Deserialize)]
struct WireRepository {
    url: String,
    path: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireDriveExclude {
    drive_id: String,
    paths: Vec<String>,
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
    let kind = match row.kind.as_str() {
        "cloud" => MachineKind::Cloud,
        "user" => MachineKind::User,
        _ => return Err(MachineTableParseFailure),
    };
    Ok(MachineRow {
        computer_id: ComputerId(row.computer_id),
        kind,
        working_directory: row.working_directory,
        networking: row.networking,
        repositories: row
            .repositories
            .into_iter()
            .map(|repository| Repository {
                url: repository.url,
                path: repository.path,
            })
            .collect(),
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

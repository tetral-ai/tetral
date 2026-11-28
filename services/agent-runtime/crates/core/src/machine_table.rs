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
    rows.into_iter()
        .map(|row| {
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
        })
        .collect()
}

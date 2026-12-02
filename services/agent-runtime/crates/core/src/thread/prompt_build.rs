use std::sync::Arc;

use serde::Serialize;

use crate::machine_table::{MachineKind, MachineRow};
use crate::prompt::{CacheHint, FrozenPrompt, SegmentKind, SystemSegment};
use crate::session_config::SessionConfig;

pub(super) const PLATFORM_TEXT: &str = "You are Tetral Agent. You work through your tools on the computers of this session, which are listed below.\n\nFiles you write on a computer outside a drive stay on that computer. A cloud computer's machine can be replaced; its local files and running commands are then gone. Files in a drive are shared by every computer of this session and are kept after it ends. Save work that must last, or that the user should receive, into a drive when this session has one.\n\nMessages from the platform tell you when a computer, a drive or your tools change.";

const COMPUTERS_HEADING: &str = "Computers of this session:";

#[derive(Serialize)]
struct AnnouncedDrive<'a> {
    drive_id: &'a str,
    access: &'a str,
}

#[derive(Serialize)]
struct Announced<'a> {
    generation: i64,
    drives: Vec<AnnouncedDrive<'a>>,
    computers: Vec<&'a str>,
}

pub(super) fn computer_line(row: &MachineRow, config: &SessionConfig) -> String {
    let mut line = match row.kind {
        MachineKind::Cloud => format!(
            "{}: cloud computer, working directory {}",
            row.computer_id.0, row.working_directory
        ),
        MachineKind::User => format!(
            "{}: user computer, working directory {}, networking {}",
            row.computer_id.0,
            row.working_directory,
            row.networking_type()
        ),
    };
    for exclude in &row.drive_exclude {
        let bound = config
            .drives
            .iter()
            .any(|drive| drive.drive_id == exclude.drive_id);
        if !bound || exclude.paths.is_empty() {
            continue;
        }
        let verb = if exclude.paths.len() == 1 {
            "is"
        } else {
            "are"
        };
        line.push_str(&format!(
            "; {}: {} {verb} not on this computer",
            exclude.drive_id.0,
            exclude.paths.join(", ")
        ));
    }
    line
}

fn computer_part(config: &SessionConfig, machine_table: &[MachineRow]) -> String {
    let mut part = COMPUTERS_HEADING.to_owned();
    for row in machine_table {
        part.push_str("\n- ");
        part.push_str(&computer_line(row, config));
    }
    part
}

pub(super) fn announced_state(config: &SessionConfig, machine_table: &[MachineRow]) -> Arc<str> {
    let announced = Announced {
        generation: config.generation.0,
        drives: config
            .drives
            .iter()
            .map(|drive| AnnouncedDrive {
                drive_id: &drive.drive_id.0,
                access: &drive.access,
            })
            .collect(),
        computers: machine_table
            .iter()
            .map(|row| row.computer_id.0.as_str())
            .collect(),
    };
    match serde_json::to_string(&announced) {
        Ok(text) => text.into(),
        Err(_) => panic!("an announced state encodes as JSON"),
    }
}

pub(super) fn build_prompt(
    config: &SessionConfig,
    machine_table: &[MachineRow],
) -> (FrozenPrompt, Arc<str>) {
    let mut segments = vec![SystemSegment {
        kind: SegmentKind::Base,
        cache: CacheHint::Stable,
        text: PLATFORM_TEXT.into(),
    }];
    if let Some(system) = &config.system {
        segments.push(SystemSegment {
            kind: SegmentKind::Agent,
            cache: CacheHint::Session,
            text: system.as_str().into(),
        });
    }
    segments.push(SystemSegment {
        kind: SegmentKind::Computers,
        cache: CacheHint::Session,
        text: computer_part(config, machine_table).into(),
    });
    (
        FrozenPrompt {
            segments: segments.into(),
            tools: Vec::new().into(),
        },
        announced_state(config, machine_table),
    )
}

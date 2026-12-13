use std::sync::Arc;

use crate::ids::{ComputerId, DriveId};
use crate::machine_table::{MachineKind, MachineRow};
use crate::prompt::{
    Announced, CacheHint, DriveSettings, FrozenPrompt, SegmentKind, SystemSegment,
};
use crate::session_config::{Access, DriveAccess, SessionConfig};
use crate::tools::catalog::{ScriptDefaults, ScriptOffer};
use crate::tools::catalog::{Tool, Toolbox};
use crate::tools::script_catalog::{CUSTOM, Listed, Listing, SourceListing, path_of, tool_list};

pub(super) const PLATFORM_TEXT: &str = "You are Tetral Agent. You work through your tools on the computers of this session, which are listed below.\n\nFiles you write on a computer outside a drive stay on that computer. An ephemeral sandbox belongs to this session and can be replaced; its local files and running commands are then gone. A persistent machine or container outlives this session. Files in a drive are shared by every computer of this session and are kept after it ends. Save work that must last, or that the user should receive, into a drive when this session has one.\n\nMessages from the platform tell you when a computer, a drive or your tools change.";

const COMPUTERS_HEADING: &str = "Computers of this session:";
const NO_COMPUTER: &str = " none. A tool that runs on a computer is refused until a message from the platform tells you one was added.";
const DRIVES_HEADING: &str = "Drives of this session:";
const DRIVES_CLOSING: &str = "When a Skill may help, look in these Skills folders for one that fits, and use it if it does.\n$TETRAL_DRIVES is set in your commands' environment; edit and view_image take the absolute path, which a command such as echo \"$TETRAL_DRIVES\" prints.";

fn access_words(access: Access) -> &'static str {
    match access {
        Access::ReadOnly => "read-only",
        Access::ReadWrite => "read-write",
    }
}

fn absent(paths: &[String]) -> String {
    let verb = if paths.len() == 1 { "is" } else { "are" };
    format!("{} {verb} not on this computer", paths.join(", "))
}

pub(super) fn computer_line(row: &MachineRow, drives: &[DriveAccess]) -> String {
    let mut line = match row.kind {
        MachineKind::EphemeralSandbox => format!(
            "{}: ephemeral sandbox, working directory {}, networking {}; commands run unsandboxed",
            row.computer_id.0,
            row.working_directory,
            row.networking_type()
        ),
        MachineKind::PersistentMachine => format!(
            "{}: persistent machine, working directory {}, networking {}; commands run in a sandbox",
            row.computer_id.0,
            row.working_directory,
            row.networking_type()
        ),
        MachineKind::PersistentContainer => format!(
            "{}: persistent container, working directory {}; commands run unsandboxed",
            row.computer_id.0, row.working_directory
        ),
    };
    for exclude in &row.drive_exclude {
        let bound = drives
            .iter()
            .any(|drive| drive.drive_id == exclude.drive_id);
        if bound && !exclude.paths.is_empty() {
            line.push_str(&format!(
                "; {}: {}",
                exclude.drive_id.0,
                absent(&exclude.paths)
            ));
        }
    }
    line
}

fn drive_line(drive: &DriveAccess, settings: &DriveSettings) -> String {
    let id = &drive.drive_id.0;
    let mut line = format!(
        "$TETRAL_DRIVES/{id} ({}). Memory folder: $TETRAL_DRIVES/{id}/{}. Skills folder: $TETRAL_DRIVES/{id}/{}.",
        access_words(drive.access),
        settings.memory_path,
        settings.skills_path
    );
    if let Some(instructions) = settings
        .memory_instructions
        .as_deref()
        .filter(|instructions| !instructions.is_empty())
    {
        line.push_str("\n  Memory instructions: ");
        line.push_str(instructions);
    }
    line
}

fn drive_part(drives: &[DriveAccess], settings: &[DriveSettings]) -> String {
    let mut part = DRIVES_HEADING.to_owned();
    for (drive, settings) in drives.iter().zip(settings) {
        part.push_str("\n- ");
        part.push_str(&drive_line(drive, settings));
    }
    part.push('\n');
    part.push_str(DRIVES_CLOSING);
    part
}

fn computer_part(drives: &[DriveAccess], machine_table: &[MachineRow]) -> String {
    let mut part = COMPUTERS_HEADING.to_owned();
    if machine_table.is_empty() {
        part.push_str(NO_COMPUTER);
    }
    for row in machine_table {
        part.push_str("\n- ");
        part.push_str(&computer_line(row, drives));
    }
    part
}

pub(super) fn current_state(
    config: &SessionConfig,
    machine_table: &[MachineRow],
    toolbox: &Toolbox,
) -> Announced {
    Announced {
        tools: toolbox.enabled(config),
        generation: config.generation,
        drives: config.drives.clone(),
        computers: machine_table
            .iter()
            .map(|row| row.computer_id.clone())
            .collect(),
    }
}

pub(super) fn build_prompt(
    config: &SessionConfig,
    machine_table: &[MachineRow],
    settings: &[DriveSettings],
    toolbox: &Toolbox,
    offer: &ScriptOffer,
) -> FrozenPrompt {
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
    if !config.drives.is_empty() {
        segments.push(SystemSegment {
            kind: SegmentKind::Drives,
            cache: CacheHint::Session,
            text: drive_part(&config.drives, settings).into(),
        });
    }
    segments.push(SystemSegment {
        kind: SegmentKind::Computers,
        cache: CacheHint::Session,
        text: computer_part(&config.drives, machine_table).into(),
    });
    FrozenPrompt {
        segments: segments.into(),
        tools: toolbox.specs(config, offer),
    }
}

pub(super) fn script_offer(
    defaults: ScriptDefaults,
    config: &SessionConfig,
    servers: Vec<SourceListing>,
) -> ScriptOffer {
    ScriptOffer {
        defaults,
        tool_list: tool_list(&with_custom(config, servers)).into(),
    }
}

fn with_custom(config: &SessionConfig, servers: Vec<SourceListing>) -> Vec<SourceListing> {
    let mut sources = servers;
    if !config.tool_policy.custom.is_empty() {
        sources.push(SourceListing {
            source: CUSTOM.into(),
            listing: Listing::Tools(
                config
                    .tool_policy
                    .custom
                    .iter()
                    .map(|tool| Listed {
                        path: path_of(Some(CUSTOM), &tool.name),
                        description: Arc::clone(&tool.description),
                    })
                    .collect(),
            ),
        });
    }
    sources
}

pub(super) fn tools_removed(removed: &[Tool]) -> String {
    let names: Vec<&str> = removed.iter().map(|tool| tool.name()).collect();
    format!(
        "Your tools changed. Built-in tools removed: {}; do not call them.",
        names.join(", ")
    )
}

pub(super) fn computer_added(row: &MachineRow, drives: &[DriveAccess]) -> String {
    format!("Computer added: {}", computer_line(row, drives))
}

pub(super) fn computer_removed(computer: &ComputerId) -> String {
    format!(
        "Computer removed: {}. It is no longer available; do not use it.",
        computer.0
    )
}

pub(super) fn computer_replaced(computer: &ComputerId) -> String {
    format!(
        "Computer {} was replaced by a new machine. Its local files and running commands are gone; its drives are intact.",
        computer.0
    )
}

pub(super) fn drives_added(announced: &Announced, drives: &[DriveAccess]) -> Vec<DriveId> {
    drives
        .iter()
        .filter(|drive| !holds(&announced.drives, &drive.drive_id))
        .map(|drive| drive.drive_id.clone())
        .collect()
}

fn holds(drives: &[DriveAccess], drive: &DriveId) -> bool {
    drives.iter().any(|held| held.drive_id == *drive)
}

pub(super) fn drives_changed(
    announced: &Announced,
    drives: &[DriveAccess],
    added: &[DriveSettings],
    machine_table: &[MachineRow],
) -> String {
    let mut text = "Your drives changed.".to_owned();
    let mut added = added.iter();
    for drive in drives {
        match announced
            .drives
            .iter()
            .find(|held| held.drive_id == drive.drive_id)
        {
            Some(held) if held.access == drive.access => {}
            Some(_) => text.push_str(&format!(
                " Access changed: $TETRAL_DRIVES/{} is now {}.",
                drive.drive_id.0,
                access_words(drive.access)
            )),
            None => {
                let Some(settings) = added.next() else {
                    panic!("the notice of an added drive is built with that drive's settings");
                };
                text.push_str(" Added: ");
                text.push_str(&drive_line(drive, settings));
                for computer in &announced.computers {
                    let excluded = machine_table
                        .iter()
                        .find(|row| row.computer_id == *computer)
                        .and_then(|row| {
                            row.drive_exclude
                                .iter()
                                .find(|exclude| exclude.drive_id == drive.drive_id)
                        })
                        .filter(|exclude| !exclude.paths.is_empty());
                    if let Some(exclude) = excluded {
                        text.push_str(&format!(" On {}: {}.", computer.0, absent(&exclude.paths)));
                    }
                }
            }
        }
    }
    for held in &announced.drives {
        if !holds(drives, &held.drive_id) {
            text.push_str(&format!(" Removed: $TETRAL_DRIVES/{}.", held.drive_id.0));
        }
    }
    text
}

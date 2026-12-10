use std::sync::Arc;

use crate::ids::{ComputerId, NoticeKey, PromptVersion, RuntimeInputId};
use crate::machine_table::{MachineChange, MachineRow};
use crate::prompt::Announced;
use crate::session_config::{DriveAccess, SessionConfig};
use crate::thread::inputs::NoticeBody;
use crate::thread::prompt_build::{
    computer_added, computer_removed, computer_replaced, tools_removed,
};
use crate::thread::snapshot::{ThreadAgent, ThreadRole};
use crate::thread::task::Resident;
use crate::tools::catalog::Tool;

pub(super) struct CatchUp {
    pub(super) version: PromptVersion,
    pub(super) config: Arc<SessionConfig>,
    pub(super) machine_table: Arc<[MachineRow]>,
}

pub(super) struct Telling {
    pub(super) key: NoticeKey,
    pub(super) text: Arc<str>,
    pub(super) announced: Announced,
    pub(super) input: Option<RuntimeInputId>,
}

pub(super) struct DriveChange {
    pub(super) key: NoticeKey,
    pub(super) drives: Vec<DriveAccess>,
    pub(super) machine_table: Arc<[MachineRow]>,
}

pub(super) enum Owed {
    Notice(Telling),
    Drives(DriveChange),
}

enum Next {
    Owed(Owed),
    CaughtUp,
    Told(RuntimeInputId),
    Nothing,
}

pub(super) fn owed(thread: &mut Resident) -> Option<Owed> {
    loop {
        match next(thread) {
            Next::Owed(owed) => return Some(owed),
            Next::CaughtUp => thread.catch_up = None,
            Next::Told(input) => thread.stored.inputs.confirm(&input),
            Next::Nothing => return None,
        }
    }
}

fn next(thread: &Resident) -> Next {
    let Some(prompt) = &thread.stored.prompt else {
        return Next::Nothing;
    };
    let announced = &prompt.announced;
    if let Some(key) = thread.scripts.owed_notice() {
        return Next::Owed(Owed::Notice(Telling {
            key,
            text: String::new().into(),
            announced: announced.clone(),
            input: None,
        }));
    }
    let told = |computers| Announced {
        generation: thread.config.generation,
        drives: announced.drives.clone(),
        computers,
        tools: announced.tools.clone(),
    };
    let tools_of = |key: NoticeKey| {
        let held: Vec<Tool> = thread
            .toolbox
            .enabled(&thread.config)
            .into_iter()
            .filter(|tool| {
                prompt
                    .frozen
                    .tools
                    .iter()
                    .any(|spec| spec.name.as_ref() == tool.name())
            })
            .collect();
        if held == announced.tools {
            return None;
        }
        let removed: Vec<Tool> = announced
            .tools
            .iter()
            .copied()
            .filter(|tool| !held.contains(tool))
            .collect();
        Some(Owed::Notice(Telling {
            key,
            text: if removed.is_empty()
                || matches!(thread.stored.facts.agent, ThreadAgent::Predefined { .. })
            {
                String::new().into()
            } else {
                tools_removed(&removed).into()
            },
            announced: Announced {
                generation: thread.config.generation,
                drives: announced.drives.clone(),
                computers: announced.computers.clone(),
                tools: held,
            },
            input: None,
        }))
    };
    if let Some(catch_up) = &thread.catch_up {
        let key = |kind: &str| NoticeKey(format!("notice:catchup:{}:{kind}", catch_up.version.0));
        let stays = |computer: &ComputerId| {
            catch_up
                .machine_table
                .iter()
                .any(|row| row.computer_id == *computer)
        };
        if announced.computers.iter().any(|computer| !stays(computer)) {
            let (kept, removed): (Vec<_>, Vec<_>) =
                announced.computers.iter().cloned().partition(stays);
            let texts: Vec<String> = removed.iter().map(computer_removed).collect();
            return Next::Owed(Owed::Notice(Telling {
                key: key("computers_removed"),
                text: texts.join(" ").into(),
                announced: told(kept),
                input: None,
            }));
        }
        let added: Vec<&MachineRow> = catch_up
            .machine_table
            .iter()
            .filter(|row| !announced.computers.contains(&row.computer_id))
            .collect();
        if !added.is_empty() {
            let texts: Vec<String> = added
                .iter()
                .map(|row| computer_added(row, &catch_up.config.drives))
                .collect();
            let mut computers = announced.computers.clone();
            computers.extend(added.iter().map(|row| row.computer_id.clone()));
            return Next::Owed(Owed::Notice(Telling {
                key: key("computers_added"),
                text: texts.join(" ").into(),
                announced: told(computers),
                input: None,
            }));
        }
        if let Some(owed) = tools_of(key("tools")) {
            return Next::Owed(owed);
        }
        if announced.drives != catch_up.config.drives {
            return Next::Owed(Owed::Drives(DriveChange {
                key: key("drives"),
                drives: catch_up.config.drives.clone(),
                machine_table: Arc::clone(&catch_up.machine_table),
            }));
        }
        return Next::CaughtUp;
    }
    if let Some(notice) = thread.stored.inputs.notices().first() {
        let key = NoticeKey(format!("input:{}", notice.id.0));
        if thread.stored.history.holds_notice(&key) {
            return Next::Told(notice.id.clone());
        }
        let mut computers = announced.computers.clone();
        let text = match &notice.body {
            NoticeBody::DriveSync => String::new(),
            NoticeBody::MachineMessage(message) => {
                let computer = &message.row.computer_id;
                let held = computers.contains(computer);
                match message.change {
                    MachineChange::Added if held => String::new(),
                    MachineChange::Added => {
                        computers.push(computer.clone());
                        computer_added(&message.row, &thread.config.drives)
                    }
                    MachineChange::Removed if held => {
                        computers.retain(|held| held != computer);
                        computer_removed(computer)
                    }
                    MachineChange::Removed => String::new(),
                    MachineChange::Replaced => computer_replaced(computer),
                }
            }
        };
        if text.is_empty()
            && matches!(notice.body, NoticeBody::MachineMessage(_))
            && thread.stored.facts.role != ThreadRole::Main
        {
            return Next::Told(notice.id.clone());
        }
        return Next::Owed(Owed::Notice(Telling {
            key,
            text: text.into(),
            announced: told(computers),
            input: Some(notice.id.clone()),
        }));
    }
    if let Some(owed) = tools_of(NoticeKey(format!(
        "notice:{}:tools",
        thread.config.generation.0
    ))) {
        return Next::Owed(owed);
    }
    if announced.drives != thread.config.drives {
        return Next::Owed(Owed::Drives(DriveChange {
            key: NoticeKey(format!("notice:{}:drives", thread.config.generation.0)),
            drives: thread.config.drives.clone(),
            machine_table: Arc::clone(&thread.machine_table),
        }));
    }
    Next::Nothing
}

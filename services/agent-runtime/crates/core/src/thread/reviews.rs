use std::future::Future;
use std::sync::Arc;

use tetral_observability::in_current_span;
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Mark, QueueReceiver, QueueSender, Spawner, StopSignal, Stopped,
    bounded_queue, race,
};

use crate::context::{ContextEntry, EntryKind};
use crate::ids::{ModelRequestId, ModelToolCallId, ReviewToken, RunId};
use crate::machine_table::MachineRow;
use crate::ports::reviewer_port::{Recorded, ReviewInput, Staged};
use crate::ports::script_port::Hints;
use crate::ports::{
    ContextPort, MachineToolPort, ModelPort, ReviewerPort, ScriptPort, SubAgentPort, TurnPort,
};
use crate::review::conversation::{Conversation, Place};
use crate::review::material::OpenTurn;
use crate::review::messages::{Listing, MessageView};
use crate::thread::task::{Resident, ThreadExit, through};
use crate::thread::turn::{Commands, Desk, Halt, Refusal, failed_call};

const WORDS_OF_A_REVIEW: usize = 1;

pub(super) struct Verdict {
    token: ReviewToken,
    pub(super) staged: Staged,
    pub(super) recorded: QueueSender<Recorded>,
}

impl Verdict {
    pub(super) fn token(&self) -> ReviewToken {
        self.token
    }
}

#[derive(Default)]
pub(super) struct Cleanups(Vec<Mark>);

impl Cleanups {
    pub(super) fn begin(&mut self) -> Mark {
        self.0.retain(|ended| !ended.is_set());
        let ended = Mark::default();
        self.0.push(ended.clone());
        ended
    }

    pub(super) fn owed(&self) -> bool {
        self.0.iter().any(|ended| !ended.is_set())
    }

    pub(super) fn ended(&self, signal: &StopSignal) -> impl Future<Output = ()> + use<> {
        let begun = self.0.clone();
        let signal = signal.clone();
        async move {
            for ended in begun {
                if race(&signal, ended.wait()).await.is_err() {
                    return;
                }
            }
        }
    }
}

pub(super) struct Subject {
    pub(super) request: ModelRequestId,
    pub(super) call: ModelToolCallId,
    pub(super) system: Option<Arc<str>>,
    pub(super) instructions: Option<Arc<str>>,
    pub(super) tool: Arc<str>,
    pub(super) input: Arc<str>,
    pub(super) annotations: Option<Hints>,
    pub(super) machine: Option<MachineRow>,
}

pub(super) async fn developer_messages<B, M, R>(
    desk: &Desk<B, M, R>,
    thread: &mut Resident,
    commands: &mut Commands,
) -> Result<Arc<MessageView>, Halt>
where
    B: ContextPort + TurnPort + MachineToolPort + SubAgentPort + ScriptPort,
    M: ModelPort,
    R: ReviewerPort,
{
    loop {
        let mark = match desk.developer_messages.read(&desk.signal).await {
            Ok(Listing::Current(messages)) => return Ok(messages),
            Ok(Listing::OwesARead(mark)) => mark,
            Err(Stopped) => return Err(Halt::Leaves(ThreadExit::Stopped)),
        };
        let read = through(
            thread,
            commands,
            &desk.signal,
            desk.calls
                .read_developer_messages(&desk.signal, &desk.scope),
        )
        .await;
        match read {
            Ok(loaded) => {
                desk.developer_messages
                    .loaded(loaded, mark, &desk.signal)
                    .await;
            }
            Err(failure) => return Err(failed_call(&failure, Refusal::OfATurnWrite)),
        }
    }
}

fn open_turn(history: &[Arc<ContextEntry>], run: &RunId) -> OpenTurn {
    let run = run.0.strip_prefix("evt_").unwrap_or(&run.0);
    let of_the_run = format!("mreq_{run}_");
    history
        .iter()
        .position(|entry| {
            entry.kind == EntryKind::Assistant
                && entry
                    .request
                    .as_ref()
                    .is_some_and(|request| request.0.starts_with(&of_the_run))
        })
        .map_or(OpenTurn::None, OpenTurn::From)
}

pub(super) struct Reviews {
    owner: Spawner,
    verdicts: QueueReceiver<Verdict>,
    reporter: QueueSender<Verdict>,
    awaited: Option<(ReviewToken, Mark)>,
}

impl Reviews {
    pub(super) fn of(owner: &Spawner) -> Reviews {
        let (reporter, verdicts) = bounded_queue(DEFAULT_QUEUE_BOUND);
        Reviews {
            owner: owner.clone(),
            verdicts,
            reporter,
            awaited: None,
        }
    }

    pub(super) fn begin<R: ReviewerPort>(
        &mut self,
        reviewer: &R,
        input: ReviewInput,
        cleaned: Mark,
        handing: QueueSender<Arc<Conversation>>,
    ) {
        let token = input.review_token;
        let cancel = Mark::default();
        let reviewing = reviewer.review(&self.owner, input, cancel.clone());
        let reviewer = reviewer.clone();
        let owner = self.owner.clone();
        let reporter = self.reporter.clone();
        drop(self.owner.spawn(in_current_span(async move {
            let signal = owner.signal();
            let (staged, held) = reviewing.await;
            let (recorded, mut said) = bounded_queue(WORDS_OF_A_REVIEW);
            let verdict = Verdict {
                token,
                staged,
                recorded,
            };
            drop(reporter.send(verdict, &signal, None).await);
            let said = async move {
                let word = said.receive(&signal).await;
                word.ok().flatten().unwrap_or(Recorded::Nothing)
            };
            let compacted = reviewer.clean(&owner, held, said).await;
            if let Some(conversation) = compacted {
                drop(handing.send(conversation, &owner.signal(), None).await);
            }
            cleaned.set();
        })));
        self.awaited = Some((token, cancel));
    }

    pub(super) fn begin_of<B, M, R>(
        &mut self,
        desk: &Desk<B, M, R>,
        thread: &mut Resident,
        messages: Arc<MessageView>,
        asked: Subject,
    ) -> Place
    where
        R: ReviewerPort,
    {
        let cleaned = thread.cleanups.begin();
        let (handing, handed) = bounded_queue(1);
        let taken = thread.review_seat.take(&messages, &cleaned, handed);
        let history: Arc<[Arc<ContextEntry>]> = thread
            .stored
            .inherited
            .iter()
            .chain(thread.stored.history.view())
            .cloned()
            .collect();
        let review_token = thread.next_review_token();
        thread.meter.review_began(review_token);
        let Some(run) = thread.stored.facts.run.as_ref() else {
            panic!("a call is reviewed in a run");
        };
        let input = ReviewInput {
            scope: desk.scope.clone(),
            request: asked.request,
            call: asked.call,
            review_token,
            agent: thread.stored.facts.agent.clone(),
            system: asked.system,
            instructions: asked.instructions,
            open_turn: open_turn(&history, &run.id),
            history,
            tool: asked.tool,
            input: asked.input,
            annotations: asked.annotations,
            machine: asked.machine,
            messages,
            results: Arc::clone(&thread.review_list),
            place: taken.place,
            from: taken.from,
            auto_denials: run.auto_denials,
        };
        self.begin(&desk.reviewer, input, cleaned, handing);
        taken.place
    }

    pub(super) fn cancel(&mut self) -> Option<ReviewToken> {
        let (token, cancel) = self.awaited.take()?;
        cancel.set();
        Some(token)
    }

    pub(super) async fn next(&mut self, signal: &StopSignal) -> Option<Verdict> {
        self.verdicts.receive(signal).await.ok().flatten()
    }

    pub(super) fn awaits(&self, verdict: &Verdict) -> bool {
        self.awaited
            .as_ref()
            .is_some_and(|(token, _)| *token == verdict.token)
    }
}

impl Drop for Reviews {
    fn drop(&mut self) {
        if let Some((_, cancel)) = self.awaited.take() {
            cancel.set();
        }
    }
}

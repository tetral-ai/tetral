use std::sync::Arc;

use tetral_runtime_kernel::{
    Instant, Mark, QueueReceiver, QueueSender, Scope, Spawner, StopSignal, bounded_queue, now,
    race, within,
};

use crate::ids::{EventId, ModelToolCallId};
use crate::ports::model_port::{
    BLOCKS_OF_A_REPLY, FailureClass, ModelEvent, ModelFailure, ModelStream, SupplyLimits,
};
use crate::ports::turn_port::{ReasoningBlock, Usage};

pub(super) struct Said {
    pub(super) call: ModelToolCallId,
    pub(super) tool: Arc<str>,
    pub(super) input: Arc<str>,
}

pub(super) enum Spoken {
    ThinkingStarted {
        event: EventId,
    },
    Text {
        event: EventId,
        reasoning: Vec<ReasoningBlock>,
        text: Arc<str>,
    },
    ToolUse {
        said: Said,
        reasoning: Vec<ReasoningBlock>,
    },
}

pub(super) enum StreamEnd {
    Finished {
        reason: Arc<str>,
        usage: Usage,
        limits: SupplyLimits,
        trailing: Vec<ReasoningBlock>,
    },
    Failed(ModelFailure),
}

pub(super) enum Heard {
    Block(Spoken),
    Ended(StreamEnd, Instant),
}

pub(super) struct Listening {
    heard: QueueReceiver<Heard>,
    ends_the_thread: Mark,
    _reader: Scope,
}

impl Listening {
    pub(super) fn to<S: ModelStream>(owner: &Spawner, stream: S, deadline: Instant) -> Listening {
        let reader = owner.child();
        let (speaker, heard) = bounded_queue(BLOCKS_OF_A_REPLY + 1);
        let ends_the_thread = Mark::default();
        drop(reader.spawn(read(
            stream,
            deadline,
            speaker,
            ends_the_thread.clone(),
            reader.signal(),
        )));
        Listening {
            heard,
            ends_the_thread,
            _reader: reader,
        }
    }

    pub(super) fn end_of_the_thread(&self) -> Mark {
        self.ends_the_thread.clone()
    }

    pub(super) async fn next(&mut self, signal: &StopSignal) -> Option<Heard> {
        self.heard.receive(signal).await.ok().flatten()
    }

    pub(super) async fn end_without_its_blocks(
        &mut self,
        signal: &StopSignal,
    ) -> Option<StreamEnd> {
        loop {
            match self.next(signal).await? {
                Heard::Block(_) => {}
                Heard::Ended(end, _) => return Some(end),
            }
        }
    }
}

async fn read<S: ModelStream>(
    mut stream: S,
    deadline: Instant,
    speaker: QueueSender<Heard>,
    ends_the_thread: Mark,
    signal: StopSignal,
) {
    let mut reasoning = Vec::new();
    let mut blocks = 0;
    let mut thoughts = 0;
    let end = loop {
        let event = match race(&signal, within(deadline, stream.next())).await {
            Ok(Ok(Some(Ok(event)))) => event,
            Ok(Ok(Some(Err(failure)))) => break StreamEnd::Failed(failure),
            Ok(Ok(None) | Err(_)) => {
                break StreamEnd::Failed(ModelFailure::of_a_stream_cut_short());
            }
            Err(_) => return,
        };
        let spoken = match event {
            ModelEvent::Finished {
                reason,
                usage,
                limits,
            } => {
                break StreamEnd::Finished {
                    reason,
                    usage,
                    limits,
                    trailing: std::mem::take(&mut reasoning),
                };
            }
            ModelEvent::Reasoning { block, .. } => {
                if thoughts == BLOCKS_OF_A_REPLY {
                    break StreamEnd::Failed(ModelFailure::of_a_reply_past_its_blocks());
                }
                thoughts += 1;
                reasoning.push(block);
                continue;
            }
            ModelEvent::ThinkingStarted { event } => Spoken::ThinkingStarted { event },
            ModelEvent::Text { event, text } => Spoken::Text {
                event,
                reasoning: std::mem::take(&mut reasoning),
                text,
            },
            ModelEvent::ToolUse { call, tool, input } => Spoken::ToolUse {
                said: Said { call, tool, input },
                reasoning: std::mem::take(&mut reasoning),
            },
        };
        if blocks == BLOCKS_OF_A_REPLY {
            break StreamEnd::Failed(ModelFailure::of_a_reply_past_its_blocks());
        }
        blocks += 1;
        if speaker
            .send(Heard::Block(spoken), &signal, None)
            .await
            .is_err()
        {
            return;
        }
    };
    let ended = now();
    drop(stream);
    if matches!(
        &end,
        StreamEnd::Failed(ModelFailure {
            class: FailureClass::Terminates,
            ..
        })
    ) {
        ends_the_thread.set();
    }
    drop(speaker.send(Heard::Ended(end, ended), &signal, None).await);
}

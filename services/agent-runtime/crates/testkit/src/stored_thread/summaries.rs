use std::collections::BTreeMap;

use serde_json::json;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    commit_compaction_response, record_model_request_spans_response, store_summary_response,
    void_summary_response,
};

use super::StoredThread;
use crate::fake_agent_controller::HeldCall;

pub const SUMMARY_METHODS: [&str; 4] = [
    "StoreSummary",
    "CommitCompaction",
    "VoidSummary",
    "RecordModelRequestSpans",
];
pub const SUMMARY_REQUEST: &str = "compaction_summary";
const BACKGROUND: &str = "background";
const SYNC: &str = "sync";
const COMPACTION: &str = "compaction";
const UNFINISHED: &str = "unfinished";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SummaryState {
    Stored,
    Swapped { sequence: i64, previous: i32 },
    Voided(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SummaryRow {
    pub request: String,
    pub path: &'static str,
    pub text: String,
    pub covers_through: i64,
    pub covered_parts: i64,
    pub state: SummaryState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpansRow {
    pub request: String,
    pub failed: bool,
    pub error_kind: Option<String>,
    pub attempt_failed: bool,
}

#[derive(Default)]
pub struct StoredSummaries {
    rows: Vec<SummaryRow>,
    spans: Vec<SpansRow>,
    background_failures: i32,
    pub background_open: bool,
    latest_path: Option<&'static str>,
    latest_run: Option<String>,
    latest_counted: Vec<String>,
    counted: BTreeMap<String, Vec<String>>,
}

impl StoredSummaries {
    pub fn rows(&self) -> &[SummaryRow] {
        &self.rows
    }

    pub fn spans(&self) -> &[SpansRow] {
        &self.spans
    }

    pub fn background_failures(&self) -> i32 {
        self.background_failures
    }

    fn stored(&self) -> Option<&SummaryRow> {
        self.rows
            .iter()
            .find(|row| row.state == SummaryState::Stored)
    }

    fn row(&mut self, request: &str) -> Option<&mut SummaryRow> {
        self.rows.iter_mut().find(|row| row.request == request)
    }
}

fn counts_a_failure(reason: &str) -> bool {
    reason != "kept_part_too_large"
}

impl StoredThread {
    pub fn latest_compaction(&self) -> Option<i64> {
        self.entries
            .iter()
            .filter(|entry| entry.kind == COMPACTION)
            .map(|entry| entry.sequence)
            .max()
    }

    pub(super) fn loaded_entries(&self) -> Vec<agent_controller::LoadedEntry> {
        let from = self.latest_compaction().unwrap_or(0);
        self.entries
            .iter()
            .filter(|entry| entry.sequence >= from)
            .cloned()
            .collect()
    }

    pub(super) fn summary_load(&self, load: &mut agent_controller::LoadContextResponse) {
        let summaries = &self.summaries;
        load.stored_summary = summaries
            .stored()
            .map(|row| agent_controller::LoadedSummary {
                model_request_id: row.request.clone(),
                path: row.path.to_owned(),
                text: row.text.clone(),
                covers_through_sequence: row.covers_through,
                covers_through_parent: false,
                covered_parts: row.covered_parts,
                counted_input_ids: summaries
                    .counted
                    .get(&row.request)
                    .cloned()
                    .unwrap_or_default(),
            });
        load.latest_compaction_path = summaries.latest_path.map(str::to_owned);
        load.latest_compaction_run_id = summaries.latest_run.clone();
        load.latest_compaction_counted_input_ids = summaries.latest_counted.clone();
        load.open_run_committed_input_ids = match &self.facts.run {
            Some(_) => self
                .committed
                .iter()
                .filter(|input| self.claimed.contains(*input))
                .cloned()
                .collect(),
            None => Vec::new(),
        };
        let from = self.latest_compaction().unwrap_or(0);
        load.latest_completed_request = load
            .latest_completed_request
            .take()
            .filter(|request| request.context_through_message_sequence >= from);
        if let Some(thread) = load.thread.as_mut() {
            thread.background_summary_failures = summaries.background_failures;
            thread.compaction_attempts = self.facts.compaction_attempts;
        }
    }

    pub(super) fn opened_summary(&mut self, request: &str, counted: Vec<String>) {
        self.summaries.counted.insert(request.to_owned(), counted);
    }

    pub(super) fn ended_summary(&mut self, asked: &agent_controller::WriteRequestEndRequest) {
        if let Some(summary) = &asked.sync_summary {
            self.summaries.rows.push(SummaryRow {
                request: asked.model_request_id.clone(),
                path: SYNC,
                text: summary.text.clone(),
                covers_through: summary.covers_through_sequence,
                covered_parts: summary.covered_parts,
                state: SummaryState::Stored,
            });
        }
        if asked.turn_error.is_some() {
            self.claim_counted(&asked.model_request_id, &asked.counted_input_ids);
        }
        if let Some(reschedule) = &asked.reschedule {
            self.facts.compaction_attempts = reschedule.attempt;
        }
    }

    fn claim_counted(&mut self, request: &str, declared: &[String]) {
        let counted = self
            .summaries
            .counted
            .get(request)
            .cloned()
            .unwrap_or_default();
        let named: Vec<String> = counted
            .into_iter()
            .filter(|input| declared.contains(input))
            .filter(|input| !self.settled.contains(input) && !self.claimed.contains(input))
            .collect();
        self.claimed.extend(named);
    }

    fn covered_parts_through(&self, through: i64) -> i64 {
        let from = self.latest_compaction().unwrap_or(0);
        self.entries
            .iter()
            .filter(|entry| entry.sequence >= from && entry.sequence <= through)
            .map(|entry| entry.parts_json.len() as i64)
            .sum()
    }

    pub(super) fn answer_about_summaries(&mut self, held: HeldCall) {
        let _ = match held.method {
            "StoreSummary" => {
                let asked = held.request::<agent_controller::StoreSummaryRequest>();
                self.summaries.background_open = false;
                let outcome = match self.summaries.stored() {
                    Some(row) if row.request == asked.model_request_id => {
                        store_summary_response::Outcome::Duplicate(
                            agent_controller::StoreSummaryDuplicate::default(),
                        )
                    }
                    Some(_) => store_summary_response::Outcome::SummaryExists(
                        agent_controller::StoreSummaryExists::default(),
                    ),
                    None => {
                        self.summaries.rows.push(SummaryRow {
                            request: asked.model_request_id.clone(),
                            path: BACKGROUND,
                            text: asked.text.clone(),
                            covers_through: asked.covers_through_sequence,
                            covered_parts: asked.covered_parts,
                            state: SummaryState::Stored,
                        });
                        self.ended_requests
                            .push(agent_controller::LoadedModelRequest {
                                model_request_id: asked.model_request_id.clone(),
                                request_kind: SUMMARY_REQUEST.to_owned(),
                                start_event_id: asked.start_event_id.clone(),
                                state: "completed".to_owned(),
                                usage: asked.usage.clone(),
                                ..Default::default()
                            });
                        store_summary_response::Outcome::Stored(
                            agent_controller::StoreSummaryStored::default(),
                        )
                    }
                };
                held.answer(&agent_controller::StoreSummaryResponse {
                    outcome: Some(outcome),
                })
            }
            "CommitCompaction" => {
                let asked = held.request::<agent_controller::CommitCompactionRequest>();
                let swapped = self
                    .summaries
                    .rows
                    .iter()
                    .find(|row| row.request == asked.model_request_id)
                    .cloned();
                let Some(row) = swapped else {
                    panic!("a compaction names a summary that the thread stored");
                };
                let outcome = match row.state {
                    SummaryState::Swapped { sequence, previous } => {
                        commit_compaction_response::Outcome::Duplicate(
                            agent_controller::CommitCompactionDuplicate {
                                message_sequence: sequence,
                                previous_background_summary_failures: previous,
                            },
                        )
                    }
                    SummaryState::Voided(_) => {
                        panic!("a voided summary is not swapped in")
                    }
                    SummaryState::Stored
                        if asked.expected_prompt_version.is_some()
                            && self.covered_parts_through(row.covers_through)
                                != row.covered_parts =>
                    {
                        commit_compaction_response::Outcome::EntryChanged(
                            agent_controller::CommitCompactionEntryChanged::default(),
                        )
                    }
                    SummaryState::Stored
                        if asked
                            .expected_prompt_version
                            .is_some_and(|expected| expected != self.prompt_version) =>
                    {
                        commit_compaction_response::Outcome::Conflict(
                            agent_controller::CommitCompactionConflict::default(),
                        )
                    }
                    SummaryState::Stored => {
                        let message_sequence = self.place();
                        self.entries.push(agent_controller::LoadedEntry {
                            sequence: message_sequence,
                            kind: COMPACTION.to_owned(),
                            model_request_id: Some(row.request.clone()),
                            parts_json: vec![
                                json!({"type": "text", "text": asked.text}).to_string(),
                            ],
                            ..Default::default()
                        });
                        if asked.expected_prompt_version.is_some() {
                            self.prompt_version += 1;
                            self.prompt = Some(agent_controller::LoadedThreadPrompt {
                                prompt_version: self.prompt_version,
                                system_segments_json: asked.system_segments_json.clone(),
                                tool_definitions_json: asked.tool_definitions_json.clone(),
                                announced_state_json: asked.announced_state_json.clone(),
                            });
                        }
                        let previous = self.summaries.background_failures;
                        self.summaries.background_failures = 0;
                        self.summaries.latest_path = Some(row.path);
                        self.summaries.latest_run = self.facts.run.clone();
                        self.summaries.latest_counted = self
                            .summaries
                            .counted
                            .get(&row.request)
                            .cloned()
                            .unwrap_or_default();
                        if let Some(stored) = self.summaries.row(&row.request) {
                            stored.state = SummaryState::Swapped {
                                sequence: message_sequence,
                                previous,
                            };
                        }
                        commit_compaction_response::Outcome::Committed(
                            agent_controller::CommitCompactionCommitted {
                                message_sequence,
                                previous_background_summary_failures: previous,
                            },
                        )
                    }
                };
                held.answer(&agent_controller::CommitCompactionResponse {
                    outcome: Some(outcome),
                })
            }
            "VoidSummary" => {
                let asked = held.request::<agent_controller::VoidSummaryRequest>();
                if asked.reason == UNFINISHED {
                    self.summaries.background_open = false;
                    held.answer(&agent_controller::VoidSummaryResponse {
                        outcome: Some(void_summary_response::Outcome::Voided(
                            agent_controller::VoidSummaryVoided {
                                background_summary_failures: self.summaries.background_failures,
                            },
                        )),
                    });
                    return;
                }
                let Some(row) = self.summaries.row(&asked.model_request_id) else {
                    panic!("a void names a summary that the thread stored");
                };
                let path = row.path;
                let outcome = match &row.state {
                    SummaryState::Voided(_) => void_summary_response::Outcome::Duplicate(
                        agent_controller::VoidSummaryDuplicate {
                            background_summary_failures: self.summaries.background_failures,
                        },
                    ),
                    SummaryState::Swapped { .. } => panic!("a swapped summary is not voided"),
                    SummaryState::Stored => {
                        row.state = SummaryState::Voided(asked.reason.clone());
                        if path == BACKGROUND && counts_a_failure(&asked.reason) {
                            self.summaries.background_failures += 1;
                        }
                        if let Some(turn_error) = &asked.turn_error {
                            self.claim_counted(&asked.model_request_id, &asked.counted_input_ids);
                            self.owes_a_turn_error = true;
                            self.facts.turn_error = Some(turn_error.clone());
                            self.turn_errors.push(turn_error.clone());
                        }
                        void_summary_response::Outcome::Voided(
                            agent_controller::VoidSummaryVoided {
                                background_summary_failures: self.summaries.background_failures,
                            },
                        )
                    }
                };
                held.answer(&agent_controller::VoidSummaryResponse {
                    outcome: Some(outcome),
                })
            }
            "RecordModelRequestSpans" => {
                let asked = held.request::<agent_controller::RecordModelRequestSpansRequest>();
                if asked.attempt_failed {
                    self.summaries.background_open = false;
                }
                let recorded = self
                    .summaries
                    .spans
                    .iter()
                    .position(|row| row.request == asked.model_request_id);
                let outcome = match recorded {
                    Some(index)
                        if asked.attempt_failed && !self.summaries.spans[index].attempt_failed =>
                    {
                        self.summaries.spans[index].attempt_failed = true;
                        self.summaries.background_failures += 1;
                        record_model_request_spans_response::Outcome::Recorded(
                            agent_controller::RecordModelRequestSpansRecorded {
                                background_summary_failures: self.summaries.background_failures,
                            },
                        )
                    }
                    Some(_) => record_model_request_spans_response::Outcome::Duplicate(
                        agent_controller::RecordModelRequestSpansDuplicate {
                            background_summary_failures: self.summaries.background_failures,
                        },
                    ),
                    None => {
                        self.summaries.spans.push(SpansRow {
                            request: asked.model_request_id.clone(),
                            failed: asked.failed,
                            error_kind: asked.error_kind.clone(),
                            attempt_failed: asked.attempt_failed,
                        });
                        if asked.attempt_failed {
                            self.summaries.background_failures += 1;
                        }
                        record_model_request_spans_response::Outcome::Recorded(
                            agent_controller::RecordModelRequestSpansRecorded {
                                background_summary_failures: self.summaries.background_failures,
                            },
                        )
                    }
                };
                held.answer(&agent_controller::RecordModelRequestSpansResponse {
                    outcome: Some(outcome),
                })
            }
            other => panic!("a stored thread answers the summary writes and was asked {other}"),
        };
    }
}

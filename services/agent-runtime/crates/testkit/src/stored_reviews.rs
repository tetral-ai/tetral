use std::collections::BTreeMap;

use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    admit_approval_review_input_response, close_approval_reviewer_response,
    close_out_approval_reviewer_call_response, ensure_approval_reviewer_sidecar_response,
    ensure_approval_reviewer_trunk_response,
};

use crate::fake_agent_controller::HeldCall;
use crate::stored_thread::{StoredThread, thread_of};

const REVIEW_METHODS: [&str; 5] = [
    "EnsureApprovalReviewerTrunk",
    "EnsureApprovalReviewerSidecar",
    "AdmitApprovalReviewInput",
    "CloseOutApprovalReviewerCall",
    "CloseApprovalReviewer",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredClose {
    pub reviewer: String,
    pub review: String,
    pub settlement: agent_controller::ApprovalReviewerCloseSettlementKind,
    pub event: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CloseAnswer {
    #[default]
    Closes,
    Refuses,
}

#[derive(Default)]
pub struct StoredReviews {
    threads: BTreeMap<String, StoredThread>,
    trunks: BTreeMap<String, String>,
    sidecars: Vec<String>,
    admitted: Vec<(String, String)>,
    closed_out: Vec<(String, String)>,
    closes: Vec<StoredClose>,
    pub close_answer: CloseAnswer,
}

pub fn trunk_of(reviewed: &str) -> String {
    format!("thrd_aprv_trunk_of_{reviewed}")
}

pub fn sidecar_of(review: &str) -> String {
    format!("thrd_aprv_beside_{review}")
}

pub fn input_of(review: &str) -> String {
    format!("rin_of_{review}")
}

impl StoredReviews {
    pub fn thread(&self, reviewer: &str) -> Option<&StoredThread> {
        self.threads.get(reviewer)
    }

    pub fn thread_mut(&mut self, reviewer: &str) -> Option<&mut StoredThread> {
        self.threads.get_mut(reviewer)
    }

    pub fn threads(&self) -> Vec<&str> {
        self.threads.keys().map(String::as_str).collect()
    }

    pub fn trunk(&self, reviewed: &str) -> Option<&StoredThread> {
        self.trunks
            .get(reviewed)
            .and_then(|reviewer| self.threads.get(reviewer))
    }

    pub fn sidecars(&self) -> &[String] {
        &self.sidecars
    }

    pub fn admitted(&self) -> &[(String, String)] {
        &self.admitted
    }

    pub fn closed_out(&self) -> &[(String, String)] {
        &self.closed_out
    }

    pub fn closes(&self) -> &[StoredClose] {
        &self.closes
    }

    pub fn is_about_a_review(&self, held: &HeldCall) -> bool {
        REVIEW_METHODS.contains(&held.method) || self.threads.contains_key(&thread_of(held))
    }

    pub fn answer(&mut self, held: HeldCall) {
        let thread = thread_of(&held);
        let _ = match held.method {
            "EnsureApprovalReviewerTrunk" => {
                let reviewer = trunk_of(&thread);
                let known = self.trunks.insert(thread, reviewer.clone()).is_some();
                self.threads.entry(reviewer.clone()).or_default();
                let outcome = if known {
                    ensure_approval_reviewer_trunk_response::Outcome::Duplicate(
                        agent_controller::EnsureApprovalReviewerTrunkDuplicate {
                            reviewer_thread_id: reviewer,
                        },
                    )
                } else {
                    ensure_approval_reviewer_trunk_response::Outcome::Committed(
                        agent_controller::EnsureApprovalReviewerTrunkCommitted {
                            reviewer_thread_id: reviewer,
                        },
                    )
                };
                held.answer(&agent_controller::EnsureApprovalReviewerTrunkResponse {
                    outcome: Some(outcome),
                })
            }
            "EnsureApprovalReviewerSidecar" => {
                let asked =
                    held.request::<agent_controller::EnsureApprovalReviewerSidecarRequest>();
                let reviewer = sidecar_of(&asked.review_id);
                self.threads.entry(reviewer.clone()).or_default();
                if !self.sidecars.contains(&asked.review_id) {
                    self.sidecars.push(asked.review_id);
                }
                held.answer(&agent_controller::EnsureApprovalReviewerSidecarResponse {
                    outcome: Some(
                        ensure_approval_reviewer_sidecar_response::Outcome::Committed(
                            agent_controller::EnsureApprovalReviewerSidecarCommitted {
                                reviewer_thread_id: reviewer,
                            },
                        ),
                    ),
                })
            }
            "AdmitApprovalReviewInput" => {
                let asked = held.request::<agent_controller::AdmitApprovalReviewInputRequest>();
                let row = (asked.reviewer_thread_id, asked.review_id.clone());
                if !self.admitted.contains(&row) {
                    self.admitted.push(row);
                }
                held.answer(&agent_controller::AdmitApprovalReviewInputResponse {
                    outcome: Some(admit_approval_review_input_response::Outcome::Committed(
                        agent_controller::AdmitApprovalReviewInputCommitted {
                            runtime_input_id: input_of(&asked.review_id),
                        },
                    )),
                })
            }
            "CloseOutApprovalReviewerCall" => {
                let asked = held.request::<agent_controller::CloseOutApprovalReviewerCallRequest>();
                let result = self
                    .threads
                    .get_mut(&thread)
                    .and_then(|stored| stored.close_out_call(&asked.tool_use_event_id));
                self.closed_out.push((thread, asked.tool_use_event_id));
                match result {
                    Some(result) => {
                        held.answer(&agent_controller::CloseOutApprovalReviewerCallResponse {
                            outcome: Some(
                                close_out_approval_reviewer_call_response::Outcome::ClosedOut(
                                    agent_controller::ApprovalReviewerCallClosedOut {
                                        result: Some(result),
                                    },
                                ),
                            ),
                        })
                    }
                    None => held.fail(GrpcCode::NotFound),
                }
            }
            "CloseApprovalReviewer" => {
                let asked = held.request::<agent_controller::CloseApprovalReviewerRequest>();
                let settlement = asked.settlement_kind();
                self.closes.push(StoredClose {
                    reviewer: asked.reviewer_thread_id,
                    review: asked.review_id,
                    settlement,
                    event: asked.settlement_event_id,
                });
                match self.close_answer {
                    CloseAnswer::Refuses => held.fail(GrpcCode::FailedPrecondition),
                    CloseAnswer::Closes => {
                        held.answer(&agent_controller::CloseApprovalReviewerResponse {
                            outcome: Some(close_approval_reviewer_response::Outcome::Committed(
                                agent_controller::CloseApprovalReviewerCommitted {},
                            )),
                        })
                    }
                }
            }
            _ => {
                let Some(stored) = self.threads.get_mut(&thread) else {
                    panic!("a call about no review reached the stored reviews");
                };
                return stored.answer(held);
            }
        };
    }
}

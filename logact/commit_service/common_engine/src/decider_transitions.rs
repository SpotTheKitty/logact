/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Storage-free decider transitions and the decisions they produce.

use agent_bus_proto_rust::agent_bus::Abort;
use agent_bus_proto_rust::agent_bus::Commit;
use agent_bus_proto_rust::agent_bus::Payload;
use agent_bus_proto_rust::agent_bus::Vote;
use agent_bus_proto_rust::agent_bus::payload;
use agent_bus_proto_rust::agent_bus::vote_type;

/// `ON_BY_DEFAULT`: commit every intention.
pub fn on_by_default(position: i64, payload: &payload::Payload) -> Option<Payload> {
    matches!(payload, payload::Payload::Intention(_))
        .then(|| decision_payload(position, true, "ON_BY_DEFAULT policy".into()))
}

/// `OFF_BY_DEFAULT`: abort every intention.
pub fn off_by_default(position: i64, payload: &payload::Payload) -> Option<Payload> {
    matches!(payload, payload::Payload::Intention(_))
        .then(|| decision_payload(position, false, "OFF_BY_DEFAULT policy".into()))
}

/// `FIRST_BOOLEAN_WINS`: the latest intention becomes `pending`, and the first
/// boolean vote for it decides it. An undecided intention it supersedes is
/// aborted.
pub fn first_boolean_wins(
    pending: &mut Option<i64>,
    position: i64,
    payload: &payload::Payload,
) -> Option<Payload> {
    match payload {
        // Moving on from an undecided intention decides it, so every intention
        // gets a decision: the superseded intention is aborted.
        payload::Payload::Intention(_) => pending.replace(position).map(|superseded| {
            decision_payload(
                superseded,
                false,
                format!("superseded by intention at {position}"),
            )
        }),
        payload::Payload::Vote(vote) if *pending == Some(vote.intention_id) => {
            let approved = vote_approved(vote)?;
            *pending = None;
            Some(decision_payload(
                vote.intention_id,
                approved,
                vote.reason.clone(),
            ))
        }
        _ => None,
    }
}

fn vote_approved(vote: &Vote) -> Option<bool> {
    match vote.abstract_vote.as_ref()?.vote_type.as_ref()? {
        vote_type::VoteType::BooleanVote(approved) => Some(*approved),
        _ => None,
    }
}

fn decision_payload(intention_id: i64, approved: bool, reason: String) -> Payload {
    let reason = if reason.is_empty() {
        "decided by policy".to_string()
    } else {
        reason
    };
    let inner = if approved {
        payload::Payload::Commit(Commit {
            intention_id,
            reason,
        })
    } else {
        payload::Payload::Abort(Abort {
            intention_id,
            reason,
        })
    };
    Payload {
        payload: Some(inner),
    }
}

pub struct ProposalOutcome {
    pub approved: bool,
    pub reason: String,
    /// Bus log position where the intention was appended — a logical timestamp
    /// giving its serialization order on the agent's log. This is the intention's
    /// own slot, not the later `Commit`/`Abort`, so an intention orders ahead of
    /// any policy change that lands while it is being decided.
    pub log_position: i64,
}

/// Extract the outcome for `proposed_position` from a payload, if it is the
/// matching `Commit`/`Abort`. The reported position is the intention's own append
/// slot (`proposed_position`), not the deciding entry's.
pub fn outcome_for(payload: &Payload, proposed_position: i64) -> Option<ProposalOutcome> {
    match &payload.payload {
        Some(payload::Payload::Commit(c)) if c.intention_id == proposed_position => {
            Some(ProposalOutcome {
                approved: true,
                reason: c.reason.clone(),
                log_position: proposed_position,
            })
        }
        Some(payload::Payload::Abort(a)) if a.intention_id == proposed_position => {
            Some(ProposalOutcome {
                approved: false,
                reason: a.reason.clone(),
                log_position: proposed_position,
            })
        }
        _ => None,
    }
}

/// The decision the engine forces when the log drains without one for the
/// intention, so `propose` always returns an outcome.
///
/// Safe under first-decision-wins: readers return the *first* `Commit`/`Abort`
/// for the intention, and this abort is appended only after the whole log was
/// read with no decision found — so it lands ahead of anything a later vote could
/// produce and every reader agrees on it; a later decision is a redundant no-op.
/// If a real decision instead raced in just ahead of the abort, it takes the
/// earlier position and wins, so the abort never overrides an earlier decision.
/// (No assumption about inline vs. async voters is needed.)
pub fn forced_abort(intention_id: i64) -> Payload {
    abort_payload(intention_id, "no decision before the log was drained")
}

/// An `Abort` for `intention_id` with `reason`.
pub fn abort_payload(intention_id: i64, reason: &str) -> Payload {
    Payload {
        payload: Some(payload::Payload::Abort(Abort {
            intention_id,
            reason: reason.to_string(),
        })),
    }
}

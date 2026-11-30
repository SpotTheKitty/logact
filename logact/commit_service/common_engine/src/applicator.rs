/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use agent_bus_proto_rust::agent_bus::BusEntry;
use agent_bus_proto_rust::agent_bus::Payload;

/// Policy operation whose parameters were rejected during policy playback.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::AsRefStr)]
pub enum MalformedPolicyBatchKind {
    #[strum(serialize = "PolicyBatch")]
    PolicyBatch,
    #[strum(serialize = "AddVoter")]
    AddVoter,
    #[strum(serialize = "RemoveVoter")]
    RemoveVoter,
    #[strum(serialize = "DeciderPolicy")]
    DeciderPolicy,
}

/// Legacy singleton policy operation rejected outside a `PolicyBatch`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::AsRefStr)]
pub enum DeprecatedOperationKind {
    #[strum(serialize = "SetDeciderPolicy")]
    SetDeciderPolicy,
}

/// Error returned by [`Applicator::apply`].
#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    /// The entry has no header, so its log position can't be determined. The bus
    /// stamps a header on every appended entry, so this indicates a malformed
    /// entry rather than a normal condition.
    #[error("bus entry has no header; cannot determine its log position")]
    MissingHeader,

    /// Persisted engine state contains a value this binary cannot interpret.
    #[error("invalid engine state: {message}")]
    InvalidEngineState { message: String },

    /// A policy operation contains parameters that cannot be interpreted.
    #[error("malformed policy: {message}")]
    MalformedPolicy {
        kind: MalformedPolicyBatchKind,
        message: String,
    },

    /// A legacy singleton policy operation appeared outside a `PolicyBatch`.
    #[error("standalone {operation:?} is disabled; policy must use PolicyBatch")]
    DeprecatedOperation { operation: DeprecatedOperationKind },

    /// A non-storage backend or internal failure while applying.
    #[error(transparent)]
    Backend(#[from] anyhow::Error),
}

/// An applicator consumes a single `BusEntry` and may propose a follow-up
/// `Payload` to be appended to the bus. Proposals may be non-deterministic and
/// repeated on replay, so consumers must resolve competing proposals in log
/// order. The stateless voter adapter proposes a vote on each `Intention`.
#[async_trait::async_trait(?Send)]
pub trait Applicator {
    async fn apply(&self, bus_id: &str, entry: &BusEntry) -> Result<Option<Payload>, ApplyError>;
}

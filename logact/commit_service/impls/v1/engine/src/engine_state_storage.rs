/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The V1 engine's persisted engine state.

use bytes::Bytes;
use prost::Message;

use crate::ApplyError;
use crate::PerBusEngineState;
use crate::Storage;
use crate::StorageError;
use crate::StorageResult;
use crate::engine_state_key;

/// Failure while loading persisted engine state.
#[derive(Debug, thiserror::Error)]
pub enum EngineStateLoadError {
    /// Reading the state from storage failed.
    #[error(transparent)]
    Storage(StorageError),

    /// The stored bytes could not be decoded as engine state.
    #[error("decoding engine state: {0}")]
    Decode(#[source] prost::DecodeError),
}

impl From<EngineStateLoadError> for ApplyError {
    fn from(error: EngineStateLoadError) -> Self {
        match error {
            EngineStateLoadError::Storage(error) => Self::Storage(error),
            EngineStateLoadError::Decode(error) => Self::InvalidEngineState {
                message: format!("decoding engine state: {error}"),
            },
        }
    }
}

/// Load a bus's engine state from storage. Returns `(state, stored_position)`,
/// where `stored_position` is `None` if the key doesn't exist (for CAS).
pub async fn load_engine_state(
    storage: &impl Storage,
    bus_id: &str,
) -> std::result::Result<(PerBusEngineState, Option<i64>), EngineStateLoadError> {
    let stored = storage
        .get(&engine_state_key(bus_id))
        .await
        .map_err(EngineStateLoadError::Storage)?;
    Ok(match stored {
        Some((b, pos)) => (
            PerBusEngineState::decode(b.as_ref()).map_err(EngineStateLoadError::Decode)?,
            Some(pos),
        ),
        None => (PerBusEngineState::default(), None),
    })
}

/// Save a bus's engine state to storage by compare-and-swap.
pub async fn save_engine_state(
    state: &PerBusEngineState,
    storage: &impl Storage,
    bus_id: &str,
    expected: Option<i64>,
    new_position: i64,
) -> StorageResult<bool> {
    storage
        .put(
            &engine_state_key(bus_id),
            Bytes::from(state.encode_to_vec()),
            expected,
            new_position,
        )
        .await
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;

    use super::*;
    use crate::faulty_storage::FaultyStorage;

    #[test]
    fn load_preserves_storage_error_category() {
        let error = block_on(load_engine_state(&FaultyStorage::GetTimeout, "bus-1"))
            .expect_err("storage get should fail");

        assert!(
            matches!(
                error,
                EngineStateLoadError::Storage(StorageError::Timeout(_))
            ),
            "storage category should survive the engine-state boundary, got {error:?}"
        );
    }
}

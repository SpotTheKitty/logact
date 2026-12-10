/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use agentbus_api::ConditionalWriteError;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheResult;
use agentbus_api::WriteFence;
use anyhow::anyhow;
use bytes::Bytes;

fn map_error(error: ConditionalWriteError) -> WriteCacheError {
    match error {
        ConditionalWriteError::Timeout(error) => WriteCacheError::Timeout(error),
        ConditionalWriteError::TransactionConflict(error)
        | ConditionalWriteError::BackendUnavailable(error) => WriteCacheError::Unavailable(error),
        ConditionalWriteError::InternalError(error) => WriteCacheError::Internal(error),
        error @ ConditionalWriteError::ZeroWindowSize => WriteCacheError::Internal(error.into()),
    }
}

/// Persists one tenure's pending entries into `backing` with `write_fenced`
/// concurrently, calling `reclaim` after each one persists. An entry that
/// cannot be persisted or reclaimed stays pending without stopping the others,
/// and once every entry has been tried, the first such entry's error, in the
/// order given, is returned.
pub async fn persist_all<C, R, Fut>(
    backing: &C,
    space_id: &str,
    fence: &WriteFence,
    entries: impl IntoIterator<Item = (u64, Bytes)>,
    reclaim: R,
) -> WriteCacheResult<()>
where
    C: FencedConditionalWriteSpace + Clone,
    R: Fn(u64, Bytes) -> Fut,
    Fut: std::future::Future<Output = WriteCacheResult<()>>,
{
    let reclaim = &reclaim;
    futures::future::join_all(entries.into_iter().map(|(address, value)| async move {
        persist(backing, space_id, fence, address, value.clone()).await?;
        reclaim(address, value).await
    }))
    .await
    .into_iter()
    .collect()
}

/// An address already holding `value` counts as persisted.
async fn persist<C: FencedConditionalWriteSpace + Clone>(
    backing: &C,
    space_id: &str,
    fence: &WriteFence,
    address: u64,
    value: Bytes,
) -> WriteCacheResult<()> {
    let written = backing
        .clone()
        .write_fenced(space_id, address, None, value.clone(), fence.clone())
        .await
        .map_err(map_error)?;
    match written {
        FencedWriteOutcome::Written(_) => return Ok(()),
        FencedWriteOutcome::FenceMismatch | FencedWriteOutcome::AddressConflict => {}
    }
    match backing.read(space_id, address).await.map_err(map_error)? {
        Some(stored) if stored.value == value => Ok(()),
        Some(_) => Err(WriteCacheError::Internal(anyhow!(
            "{space_id} address {address} holds a different value than the cached entry"
        ))),
        None => Err(WriteCacheError::AlreadyFenced(anyhow!(
            "the fence of {space_id} was replaced before address {address} was persisted"
        ))),
    }
}

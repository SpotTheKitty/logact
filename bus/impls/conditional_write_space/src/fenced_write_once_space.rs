/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::rc::Rc;

use agentbus_api::ConditionalWriteError;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::TailResult;
use agentbus_api::TailableSpace;
use agentbus_api::WriteFence;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use anyhow::anyhow;
use bytes::Bytes;
use futures_intrusive::sync::LocalMutex;
use lru::LruCache;

const MAX_CACHED_SPACES: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// How many fenced writes one `write` tries before giving up. A writer whose
/// cached fence is stale needs two: the first fails, and the second runs after
/// taking the fence back. The third covers one more lost race.
pub const MAX_ATTEMPTS: usize = 3;

/// The fence this writer holds in each space. A space's mutex makes takeovers
/// and invalidations in that space happen one at a time. If a space is
/// evicted, its next write just takes the fence over again.
type Fences = LruCache<String, Rc<LocalMutex<Option<WriteFence>>>>;

/// A write-once space where each space is written by one writer at a time,
/// enforced with the space's fence slot.
///
/// `write` takes the space's fence, unless this writer already holds it, then
/// inserts the value with a fenced write and returns once the insert is stored,
/// so an acknowledged write is durable. Taking the fence doesn't wait for the
/// previous holder: from then on, the fence check rejects that writer's writes,
/// however late they arrive, and it takes the fence back on its own next write.
/// Writers that alternate on a space still make progress, but each switch costs
/// a takeover, so route each space to one writer.
///
/// Clones of a writer share its fences; separately constructed writers compete
/// for them. The fence is stored outside the address range, and values are
/// stored exactly as [`WriteOnceSpaceAdapter`] stores them, so plain readers
/// and writers can share a space with fenced writers. An insert by a plain
/// writer shows up as `AddressAlreadyExists`.
///
/// Each `write` makes one attempt and returns transient errors unchanged; wrap
/// the space in a retrying layer to retry them. If other writers keep taking
/// the fence, `write` gives up after [`MAX_ATTEMPTS`] tries and returns
/// `BackendUnavailable`: nothing was written, so the caller can back off and
/// retry.
///
/// [`WriteOnceSpaceAdapter`]: crate::WriteOnceSpaceAdapter
pub struct FencedWriteOnceSpace<C> {
    inner: C,
    fences: Rc<RefCell<Fences>>,
}

impl<C: Clone> Clone for FencedWriteOnceSpace<C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            fences: self.fences.clone(),
        }
    }
}

impl<C> FencedWriteOnceSpace<C> {
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            fences: Rc::new(RefCell::new(LruCache::new(MAX_CACHED_SPACES))),
        }
    }

    fn space(&self, space_id: &str) -> Rc<LocalMutex<Option<WriteFence>>> {
        self.fences
            .borrow_mut()
            .get_or_insert(space_id.to_owned(), || Rc::new(LocalMutex::new(None, true)))
            .clone()
    }
}

/// Maps errors from reads and fence takeovers. A conflict becomes
/// `BackendUnavailable`, which the caller may retry: a read writes nothing,
/// and repeating a takeover is harmless.
fn map_error(error: ConditionalWriteError) -> WriteOnceError {
    match error {
        ConditionalWriteError::Timeout(error) => WriteOnceError::Timeout(error),
        ConditionalWriteError::TransactionConflict(error)
        | ConditionalWriteError::BackendUnavailable(error) => {
            WriteOnceError::BackendUnavailable(error)
        }
        ConditionalWriteError::InternalError(error) => WriteOnceError::InternalError(error),
    }
}

/// Maps errors from the fenced write of the caller's value. A conflict becomes
/// `AmbiguousWrite`: the backend client may have retried internally, and an
/// earlier attempt may have committed.
fn map_write_error(error: ConditionalWriteError, address: u64) -> WriteOnceError {
    match error {
        ConditionalWriteError::TransactionConflict(_) => WriteOnceError::AmbiguousWrite(address),
        error => map_error(error),
    }
}

impl<C: FencedConditionalWriteSpace + Clone> FencedWriteOnceSpace<C> {
    /// The fence this writer holds in `space_id`, taking it over if needed.
    /// Returns `None` if another writer replaced the fence in the middle of
    /// the takeover.
    async fn acquire(&self, space_id: &str) -> WriteOnceResult<Option<WriteFence>> {
        let space = self.space(space_id);
        let mut held = space.lock().await;
        if let Some(fence) = held.as_ref() {
            return Ok(Some(fence.clone()));
        }
        let mut inner = self.inner.clone();
        let observed = inner.read_fence(space_id).await.map_err(map_error)?;
        let fence = inner
            .write_fence(space_id, observed.map(|entry| entry.version), Bytes::new())
            .await
            .map_err(map_error)?;
        held.clone_from(&fence);
        Ok(fence)
    }

    /// Drops the cached fence if it is still `stale`. If a clone has already
    /// replaced it with a newer fence, keeps that one.
    async fn invalidate(&self, space_id: &str, stale: &WriteFence) {
        let space = self.space(space_id);
        let mut held = space.lock().await;
        if held.as_ref() == Some(stale) {
            *held = None;
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone + 'static> WriteOnceSpace for FencedWriteOnceSpace<C> {
    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        let mut inner = self.inner.clone();
        for _ in 0..MAX_ATTEMPTS {
            let Some(fence) = self.acquire(space_id).await? else {
                continue;
            };
            let outcome = inner
                .write_fenced(space_id, address, None, value.clone(), fence.clone())
                .await
                .map_err(|error| map_write_error(error, address))?;
            match outcome {
                FencedWriteOutcome::Written(_) => return Ok(()),
                FencedWriteOutcome::FenceMismatch => self.invalidate(space_id, &fence).await,
                FencedWriteOutcome::AddressConflict => {
                    return Err(WriteOnceError::AddressAlreadyExists(address));
                }
            }
        }
        Err(WriteOnceError::BackendUnavailable(anyhow!(
            "gave up writing address {address} of space {space_id}: other writers took the fence on all {MAX_ATTEMPTS} tries"
        )))
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        Ok(self
            .inner
            .read(space_id, address)
            .await
            .map_err(map_error)?
            .map(|stored| stored.value))
    }
}

impl<C: FencedConditionalWriteSpace + Clone + 'static> TailableSpace for FencedWriteOnceSpace<C> {
    async fn tail(&self, space_id: &str, window_size: u64) -> TailResult<u64> {
        self.inner.tail(space_id, window_size).await
    }
}

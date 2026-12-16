/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::rc::Rc;

use agentbus_api::ConditionalWriteError;
use agentbus_api::ConditionalWriteResult;
use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedSpaceId;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::Tail;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteCacheResult;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use bytes::Bytes;
use futures::FutureExt;
use futures::channel::oneshot;

use super::map_error;

fn map_cache_error(error: WriteCacheError) -> WriteOnceError {
    match error {
        WriteCacheError::Timeout(error) => WriteOnceError::Timeout(error),
        WriteCacheError::Unavailable(error) => WriteOnceError::BackendUnavailable(error),
        error => WriteOnceError::InternalError(error.into()),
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

pub(super) struct CacheInstance<W> {
    pub(super) write_cache: W,
    pub(super) id: WriteCacheId,
}

impl<W: WriteCache> CacheInstance<W> {
    pub(super) async fn delete(&self) {
        if let Err(error) = self.write_cache.delete(&self.id).await {
            tracing::warn!(cache_id = %self.id.0, ?error, "write cache instance delete failed");
        }
    }
}

pub(super) enum ViewType<C, W, E> {
    View(View<C, W>),
    OwnedView(OwnedView<C, W, E>),
}

impl<C: FencedConditionalWriteSpace + Clone, W: WriteCache, E: Environment> ViewType<C, W, E> {
    pub(super) fn as_view(&self) -> View<C, W> {
        match self {
            Self::View(view) => view.clone(),
            Self::OwnedView(view) => view.as_view(),
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        match self {
            Self::View(view) => view.version(),
            Self::OwnedView(view) => view.version(),
        }
    }
}

pub(super) enum QueryOutcome<T> {
    Success(T),
    Fenced,
}

/// The cache-backed view starts its window at the contiguous tail and marks
/// each written address after it as `Stored`. The first write to each open
/// slot goes to both stores, including holes left by the previous view.
///
/// The brackets mark the active write window (`w = 4`).
///
/// ```text
/// address       4  5   6  7  8  9   10 11 12 13   14 15
/// at takeover   x  x [ -  x  -  x ]  -  -  -  -    -  -
/// later         x  x   x  x  C  x [ C  P  -  x ]  -  -
/// ```
///
/// - `x` is persisted in backing storage.
/// - `C` is acknowledged by the cache and not yet present in backing storage.
/// - `P` is pending.
/// - `-` is open.
///
/// The window assumption guarantees that every slot below the active window
/// is occupied, including writes acknowledged by the cache.
struct WriteWindowState {
    window_size: NonZeroU64,
    // Inclusive lower bound of the active write window.
    window_start: u64,
    // State of occupied and pending slots in the active write window.
    // At most window_size entries. A missing entry means the slot is open.
    slots: BTreeMap<u64, SlotState>,
}

/// State of a write in a window slot. The first request reserves a slot
/// by marking it Pending in this view.
enum SlotState {
    Pending,
    Stored,
}

/// Views with a cache use the windowed regime for all addresses. Views
/// without a cache use the backing-only regime.
enum WriteAdmission<W> {
    BackingOnly(Bytes),
    AlreadyStored,
    Pending,
    WriteBoth {
        value: Bytes,
        cache: Rc<CacheInstance<W>>,
        window_state: Rc<RefCell<WriteWindowState>>,
    },
}

impl WriteWindowState {
    fn mark_stored(&mut self, address: u64) {
        // The window may have moved past this slot while the write was in flight.
        if let Some(slot) = self.slots.get_mut(&address) {
            *slot = SlotState::Stored;
        }
    }
}

pub(super) enum WriteOutcome {
    Complete(WriteOnceResult<()>),
    /// This write made no change. Invalidate the view.
    InvalidateNotWritten,
    /// Invalidate the view and return this result.
    Invalidate(WriteOnceResult<()>),
}

struct WriteResponses {
    cache: Option<WriteCacheResult<()>>,
    backing: Option<ConditionalWriteResult<FencedWriteOutcome>>,
    reply: Option<oneshot::Sender<WriteOutcome>>,
    window_state: Rc<RefCell<WriteWindowState>>,
    space_id: Rc<str>,
    address: u64,
}

impl WriteResponses {
    fn new(
        space_id: Rc<str>,
        address: u64,
        window_state: Rc<RefCell<WriteWindowState>>,
        reply: oneshot::Sender<WriteOutcome>,
    ) -> Self {
        Self {
            cache: None,
            backing: None,
            reply: Some(reply),
            window_state,
            space_id,
            address,
        }
    }

    fn on_cache_result(&mut self, result: WriteCacheResult<()>) {
        if let Err(error) = &result {
            tracing::debug!(
                space_id = %self.space_id,
                address = self.address,
                ?error,
                "cache write failed"
            );
        }
        self.cache = Some(result);
        self.respond_regime_windowed();
    }

    fn on_backing_result(&mut self, result: ConditionalWriteResult<FencedWriteOutcome>) {
        if let Err(error) = &result {
            tracing::debug!(
                space_id = %self.space_id,
                address = self.address,
                ?error,
                "backing write failed"
            );
        }
        self.backing = Some(result);
        self.respond_regime_windowed();
    }

    // In the backing-only regime, we rely on the backing CWS to enforce
    // write-once semantics at each address.
    fn respond_regime_backing_only(
        address: u64,
        result: ConditionalWriteResult<FencedWriteOutcome>,
    ) -> WriteOutcome {
        match result {
            Ok(FencedWriteOutcome::Written(_)) => WriteOutcome::Complete(Ok(())),
            Ok(FencedWriteOutcome::FenceMismatch) => WriteOutcome::InvalidateNotWritten,
            Ok(FencedWriteOutcome::AddressConflict) => {
                WriteOutcome::Complete(Err(WriteOnceError::AddressAlreadyExists(address)))
            }
            Err(error) => WriteOutcome::Complete(Err(map_write_error(error, address))),
        }
    }

    // In the windowed regime, we rely on per-address soft state and the
    // window assumption to enforce write-once semantics.
    fn respond_regime_windowed(&mut self) {
        let Some(reply) = self.reply.take() else {
            return;
        };
        let outcome = match (&self.cache, &self.backing) {
            // This slot was empty at takeover. Every write to it under
            // this fence uses the reserved bytes, so an address conflict
            // means backing storage holds those bytes.
            (Some(Ok(())), _)
            | (_, Some(Ok(FencedWriteOutcome::Written(_) | FencedWriteOutcome::AddressConflict))) =>
            {
                self.window_state.borrow_mut().mark_stored(self.address);
                WriteOutcome::Complete(Ok(()))
            }
            (_, Some(Ok(FencedWriteOutcome::FenceMismatch))) => {
                // The cache may have accepted the write before the fence changed.
                WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(self.address)))
            }
            (Some(Err(_)), Some(Err(_))) => {
                // TODO: Include both store errors in the ambiguous write result.
                WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(self.address)))
            }
            _ => {
                // The other store has yet to reply.
                self.reply = Some(reply);
                return;
            }
        };
        let _ = reply.send(outcome);
    }
}

pub(super) struct OwnedView<C, W, E> {
    view: View<C, W>,
    environment: Rc<E>,
    window_state: Option<Rc<RefCell<WriteWindowState>>>,
}

impl<C, W, E> Clone for OwnedView<C, W, E> {
    fn clone(&self) -> Self {
        Self {
            view: self.view.clone(),
            environment: self.environment.clone(),
            window_state: self.window_state.clone(),
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone, W: WriteCache, E: Environment> OwnedView<C, W, E> {
    /// Constructed after successfully installing the writer's fence.
    pub(super) async fn new(view: View<C, W>, environment: Rc<E>) -> WriteOnceResult<Self> {
        let window_state = if view.cache_instance.is_some() {
            let tail = view
                .backing_cws
                .tail(&view.space_id)
                .await
                .map_err(map_error)?;
            Some(Rc::new(RefCell::new(WriteWindowState {
                window_size: view.backing_cws.window_size(),
                window_start: tail.contiguous_tail,
                slots: tail
                    .written_after_tail
                    .into_iter()
                    .map(|address| (address, SlotState::Stored))
                    .collect(),
            })))
        } else {
            None
        };
        Ok(Self {
            view,
            environment,
            window_state,
        })
    }

    pub(super) fn as_view(&self) -> View<C, W> {
        self.view.clone()
    }

    pub(super) fn version(&self) -> &FenceVersion {
        self.view.version()
    }

    fn admit(&self, address: u64, value: Bytes) -> WriteAdmission<W> {
        let Some((cache, window_state)) = self
            .view
            .cache_instance
            .as_ref()
            .zip(self.window_state.as_ref())
        else {
            return WriteAdmission::BackingOnly(value);
        };
        let mut window = window_state.borrow_mut();
        if address < window.window_start {
            return WriteAdmission::AlreadyStored;
        }
        match window.slots.get(&address) {
            Some(SlotState::Stored) => return WriteAdmission::AlreadyStored,
            Some(SlotState::Pending) => return WriteAdmission::Pending,
            None => {}
        }

        // The writer guarantees that every address at least one window back is written.
        let window_start = address.saturating_sub(window.window_size.get() - 1);
        if window_start > window.window_start {
            window.window_start = window_start;
            window.slots = window.slots.split_off(&window_start);
        }
        window.slots.insert(address, SlotState::Pending);
        WriteAdmission::WriteBoth {
            value,
            cache: cache.clone(),
            window_state: window_state.clone(),
        }
    }

    /// For each slot in the write window, the first request chooses the value
    /// for the life of the view. Either store can confirm those bytes.
    pub(super) async fn write(&self, address: u64, value: Bytes) -> WriteOutcome
    where
        C: 'static,
        W: Clone + 'static,
    {
        match self.admit(address, value) {
            WriteAdmission::BackingOnly(value) => {
                let result = self.view.write_to_backing(address, value).await;
                WriteResponses::respond_regime_backing_only(address, result)
            }
            WriteAdmission::AlreadyStored => {
                WriteOutcome::Complete(Err(WriteOnceError::AddressAlreadyExists(address)))
            }
            WriteAdmission::Pending => {
                // TODO: A second write to a pending address invalidates the view,
                // so the next write takes over. D137611903 or D137662528 will relax this.
                WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(address)))
            }
            WriteAdmission::WriteBoth {
                value,
                cache,
                window_state,
            } => self.write_both(address, value, cache, window_state).await,
        }
    }

    async fn write_both(
        &self,
        address: u64,
        value: Bytes,
        cache: Rc<CacheInstance<W>>,
        window_state: Rc<RefCell<WriteWindowState>>,
    ) -> WriteOutcome
    where
        C: 'static,
        W: Clone + 'static,
    {
        let view = self.view.clone();
        let (reply, received) = oneshot::channel();
        let mut responses =
            WriteResponses::new(view.space_id.clone(), address, window_state, reply);

        self.environment.spawn_local(async move {
            let cache_rpc = view.write_to_cache(&cache, address, value.clone()).fuse();
            let backing_rpc = view.write_to_backing(address, value).fuse();
            futures::pin_mut!(cache_rpc, backing_rpc);

            futures::select_biased! {
                result = cache_rpc => {
                    responses.on_cache_result(result);
                    responses.on_backing_result(backing_rpc.await);
                },
                result = backing_rpc => {
                    responses.on_backing_result(result);
                    responses.on_cache_result(cache_rpc.await);
                },
            }
        });

        received.await.unwrap_or_else(|_| {
            WriteOutcome::Invalidate(Err(WriteOnceError::AmbiguousWrite(address)))
        })
    }
}

/// A view identified by an observed or locally installed fence version.
pub struct View<C, W> {
    space_id: Rc<str>,
    backing_cws: Rc<C>,
    fence_version: FenceVersion,
    cache_instance: Option<Rc<CacheInstance<W>>>,
}

impl<C, W> Clone for View<C, W> {
    fn clone(&self) -> Self {
        Self {
            backing_cws: self.backing_cws.clone(),
            space_id: self.space_id.clone(),
            fence_version: self.fence_version.clone(),
            cache_instance: self.cache_instance.clone(),
        }
    }
}

impl<C: FencedConditionalWriteSpace, W: WriteCache> View<C, W> {
    pub(super) fn new(
        backing_cws: Rc<C>,
        space_id: Rc<str>,
        fence_version: FenceVersion,
        cache_instance: Option<Rc<CacheInstance<W>>>,
    ) -> Self {
        Self {
            backing_cws,
            space_id,
            fence_version,
            cache_instance,
        }
    }

    pub(super) fn version(&self) -> &FenceVersion {
        &self.fence_version
    }

    async fn write_to_backing(
        &self,
        address: u64,
        value: Bytes,
    ) -> ConditionalWriteResult<FencedWriteOutcome>
    where
        C: Clone,
    {
        self.backing_cws
            .as_ref()
            .clone()
            .write_fenced(&self.space_id, address, None, value, self.version())
            .await
    }

    async fn write_to_cache(
        &self,
        cache: &CacheInstance<W>,
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()>
    where
        W: Clone,
    {
        let target = FencedSpaceId {
            space_id: self.space_id.to_string(),
            fence_version: self.fence_version.clone(),
        };
        cache
            .write_cache
            .clone()
            .write(&cache.id, &target, address, value)
            .await
    }

    pub(super) async fn read(&self, address: u64) -> WriteOnceResult<QueryOutcome<Option<Bytes>>> {
        self.query(async |backing_cws| {
            backing_cws
                .read(&self.space_id, address)
                .await
                .map(|stored| stored.map(|entry| entry.value))
                .map_err(map_error)
        })
        .await
    }

    pub(super) async fn tail(&self) -> WriteOnceResult<QueryOutcome<Tail>> {
        self.query(async |backing_cws| backing_cws.tail(&self.space_id).await.map_err(map_error))
            .await
    }

    async fn flush(&self) -> WriteOnceResult<()> {
        if let Some(cache) = &self.cache_instance {
            cache
                .write_cache
                .flush(&cache.id, false)
                .await
                .map_err(map_cache_error)?;
        }
        Ok(())
    }

    /// Closes the cache to new entries and persists every accepted write.
    /// Returns false if another writer already replaced the fence.
    pub async fn seal_view(&self) -> WriteOnceResult<bool> {
        let Some(cache) = &self.cache_instance else {
            return Ok(true);
        };
        match cache.write_cache.flush(&cache.id, true).await {
            Ok(()) => Ok(true),
            // Takeover deletes a cache only after replacing its fence.
            // A fenced flush also means the backing fence has moved on.
            Err(WriteCacheError::AlreadyFenced(_) | WriteCacheError::NotFound) => Ok(false),
            Err(error) => Err(map_cache_error(error)),
        }
    }

    /// Returns the cleanup to run after a successor replaces this view's fence.
    pub(super) fn reclaim(self) -> Option<impl Future<Output = ()> + 'static>
    where
        W: 'static,
    {
        let cache = self.cache_instance?;
        Some(async move { cache.delete().await })
    }

    async fn query<T>(
        &self,
        operation: impl AsyncFnOnce(&C) -> WriteOnceResult<T>,
    ) -> WriteOnceResult<QueryOutcome<T>> {
        let result = match self.flush().await {
            Ok(()) => operation(&self.backing_cws).await,
            Err(error) => Err(error),
        };

        // A successor can replace the fence and delete the old cache before we flush.
        // Check the fence even after NotFound so the query can retry on the new view.
        let current = self
            .backing_cws
            .read_fence(&self.space_id)
            .await
            .map_err(map_error)?;
        if current.is_some_and(|fence| &fence.version == self.version()) {
            result.map(QueryOutcome::Success)
        } else {
            Ok(QueryOutcome::Fenced)
        }
    }
}

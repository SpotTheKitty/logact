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
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use anyhow::anyhow;
use bytes::Bytes;
use futures_intrusive::sync::LocalMutex;
use lru::LruCache;

mod view;

use self::view::View;
use self::view::ViewOutcome;

const MAX_CACHED_SPACES: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// How many times an operation can attempt to acquire and use a view.
pub const MAX_ATTEMPTS: usize = 3;

/// Each space's mutex serializes takeovers and invalidations on this writer.
type ViewSlot<C> = Rc<LocalMutex<Option<Rc<View<C>>>>>;
type Views<C> = LruCache<String, ViewSlot<C>>;

/// A write-once space with one view per bus, identified by its fence version.
///
/// Operations take the fence when this writer has no view. Writes check the
/// view's version atomically with the insert. Reads and tail check it after
/// querying backing storage. On fence loss, operations try a new view up to
/// [`MAX_ATTEMPTS`] times.
///
/// A write returns success after backing storage confirms the insert.
///
/// Clones share their views. Separately constructed writers can take the fence
/// from each other, so route operations for a space to the same writer. The
/// fence is outside the address range, and values use the same format as
/// [`WriteOnceSpaceAdapter`].
///
/// [`WriteOnceSpaceAdapter`]: crate::WriteOnceSpaceAdapter
#[derive(Clone)]
pub struct FencedWriteOnceSpace<C> {
    inner: C,
    views: Rc<RefCell<Views<C>>>,
}

impl<C> FencedWriteOnceSpace<C> {
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            views: Rc::new(RefCell::new(LruCache::new(MAX_CACHED_SPACES))),
        }
    }

    fn get_or_insert_view_slot(&self, space_id: &str) -> ViewSlot<C> {
        self.views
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
        ConditionalWriteError::ZeroWindowSize => WriteOnceError::ZeroWindowSize,
        ConditionalWriteError::Timeout(error) => WriteOnceError::Timeout(error),
        ConditionalWriteError::TransactionConflict(error)
        | ConditionalWriteError::BackendUnavailable(error) => {
            WriteOnceError::BackendUnavailable(error)
        }
        ConditionalWriteError::InternalError(error) => WriteOnceError::InternalError(error),
    }
}

impl<C: FencedConditionalWriteSpace + Clone> FencedWriteOnceSpace<C> {
    /// Returns `None` if another writer won the race to install a fence.
    async fn acquire(&self, space_id: &str) -> WriteOnceResult<Option<Rc<View<C>>>> {
        let view_slot = self.get_or_insert_view_slot(space_id);
        let mut installed = view_slot.lock().await;
        if let Some(view) = installed.as_ref() {
            return Ok(Some(view.clone()));
        }
        let mut inner = self.inner.clone();
        let observed = inner.read_fence(space_id).await.map_err(map_error)?;
        let fence = inner
            .write_fence(space_id, observed.map(|entry| entry.version), Bytes::new())
            .await
            .map_err(map_error)?;
        *installed = fence.map(|fence| Rc::new(View::new(inner, Rc::from(space_id), fence)));
        Ok(installed.clone())
    }

    async fn invalidate(&self, space_id: &str, stale: &Rc<View<C>>) {
        let view_slot = self.get_or_insert_view_slot(space_id);
        let mut installed = view_slot.lock().await;
        if installed
            .as_ref()
            .is_some_and(|view| Rc::ptr_eq(view, stale))
        {
            *installed = None;
        }
    }

    async fn with_view<T>(
        &self,
        space_id: &str,
        operation: impl AsyncFn(&View<C>) -> WriteOnceResult<ViewOutcome<T>>,
    ) -> WriteOnceResult<T> {
        for _ in 0..MAX_ATTEMPTS {
            let Some(view) = self.acquire(space_id).await? else {
                continue;
            };
            match operation(&view).await? {
                ViewOutcome::Success(value) => return Ok(value),
                ViewOutcome::Fenced => self.invalidate(space_id, &view).await,
            }
        }
        Err(WriteOnceError::BackendUnavailable(anyhow!(
            "could not hold the fence of space {space_id} on any of {MAX_ATTEMPTS} attempts"
        )))
    }
}

impl<C: FencedConditionalWriteSpace + Clone + 'static> WriteOnceSpace for FencedWriteOnceSpace<C> {
    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        self.with_view(space_id, async |view| {
            view.write(address, value.clone()).await
        })
        .await
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        self.with_view(space_id, async |view| view.read(address).await)
            .await
    }

    async fn tail(&self, space_id: &str, window_size: u64) -> WriteOnceResult<u64> {
        if window_size == 0 {
            return Err(WriteOnceError::ZeroWindowSize);
        }
        self.with_view(space_id, async |view| view.tail(window_size).await)
            .await
    }
}

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A test wrapper around a fenced conditional write space that lets a
//! scenario run code during an operation or make fenced writes fail.

use std::cell::Cell;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use agentbus_api::ConditionalWriteError;
use agentbus_api::ConditionalWriteResult;
use agentbus_api::ConditionalWriteSpace;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::Version;
use agentbus_api::VersionedValue;
use agentbus_api::WriteFence;
use anyhow::anyhow;
use bytes::Bytes;

/// Code to run once at the point selected by [`Behavior`].
pub type Hook = Rc<RefCell<Option<Pin<Box<dyn Future<Output = ()>>>>>>;

/// The operation to intercept and how it behaves.
#[derive(Clone, Copy, Debug)]
pub enum Behavior {
    /// Pass fenced writes through, running the hook just before the next one.
    Forward,
    /// Fail every fenced write with a transaction conflict, after running the
    /// hook. If `applied`, the write is stored first, so the conflict hides a
    /// write that took effect.
    Conflict { applied: bool },
    /// Pass fenced writes through, but when the address rejects one, decide
    /// the outcome by reading the fence slot afterwards, as ZippyDB and SQLite
    /// do. The hook runs just before that read.
    ReadBack,
    /// Reject every fenced write with `FenceMismatch`, as if the fence expired
    /// or another writer took it just before each write arrived.
    LoseFence,
    /// Run the hook after the backing read or tail has collected its result.
    AfterQuery,
}

/// Picks a [`Behavior`] through a type parameter, because `#[scenario_for]`
/// names fixtures by type.
pub trait FenceScript: 'static {
    const BEHAVIOR: Behavior;
}

pub struct Forward;
pub struct Conflict<const APPLIED: bool>;
pub struct ReadBack;
pub struct LoseFence;
pub struct AfterQuery;

impl FenceScript for Forward {
    const BEHAVIOR: Behavior = Behavior::Forward;
}

impl<const APPLIED: bool> FenceScript for Conflict<APPLIED> {
    const BEHAVIOR: Behavior = Behavior::Conflict { applied: APPLIED };
}

impl FenceScript for ReadBack {
    const BEHAVIOR: Behavior = Behavior::ReadBack;
}

impl FenceScript for LoseFence {
    const BEHAVIOR: Behavior = Behavior::LoseFence;
}

impl FenceScript for AfterQuery {
    const BEHAVIOR: Behavior = Behavior::AfterQuery;
}

/// Wraps a fenced space to inject the selected behavior. Clones share
/// the hook and the count of fenced writes.
#[derive(Clone)]
pub struct ScriptedFencedSpace<C> {
    inner: C,
    behavior: Behavior,
    hook: Hook,
    fenced_writes: Rc<Cell<usize>>,
}

impl<C> ScriptedFencedSpace<C> {
    pub fn new(inner: C, behavior: Behavior, hook: Hook, fenced_writes: Rc<Cell<usize>>) -> Self {
        Self {
            inner,
            behavior,
            hook,
            fenced_writes,
        }
    }

    async fn run_hook(&self) {
        let hook = self.hook.borrow_mut().take();
        if let Some(hook) = hook {
            hook.await;
        }
    }
}

impl<C: ConditionalWriteSpace> ConditionalWriteSpace for ScriptedFencedSpace<C> {
    async fn tail(&self, space_id: &str, window_size: u64) -> ConditionalWriteResult<u64> {
        let result = self.inner.tail(space_id, window_size).await;
        if matches!(self.behavior, Behavior::AfterQuery) {
            self.run_hook().await;
        }
        result
    }

    async fn write(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<Version>> {
        self.inner
            .write(space_id, address, expected_version, value)
            .await
    }

    async fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> ConditionalWriteResult<Option<VersionedValue>> {
        let result = self.inner.read(space_id, address).await;
        if matches!(self.behavior, Behavior::AfterQuery) {
            self.run_hook().await;
        }
        result
    }
}

impl<C: FencedConditionalWriteSpace> FencedConditionalWriteSpace for ScriptedFencedSpace<C> {
    async fn read_fence(&self, space_id: &str) -> ConditionalWriteResult<Option<WriteFence>> {
        self.inner.read_fence(space_id).await
    }

    async fn write_fence(
        &mut self,
        space_id: &str,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<WriteFence>> {
        self.inner
            .write_fence(space_id, expected_version, value)
            .await
    }

    async fn write_fenced(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
        fence: WriteFence,
    ) -> ConditionalWriteResult<FencedWriteOutcome> {
        self.fenced_writes.set(self.fenced_writes.get() + 1);
        match self.behavior {
            Behavior::Forward => {
                self.run_hook().await;
                self.inner
                    .write_fenced(space_id, address, expected_version, value, fence)
                    .await
            }
            Behavior::Conflict { applied } => {
                self.run_hook().await;
                if applied {
                    self.inner
                        .write_fenced(space_id, address, expected_version, value, fence)
                        .await?;
                }
                Err(ConditionalWriteError::TransactionConflict(anyhow!(
                    "injected conflict"
                )))
            }
            Behavior::ReadBack => {
                let outcome = self
                    .inner
                    .write_fenced(space_id, address, expected_version, value, fence.clone())
                    .await?;
                if outcome != FencedWriteOutcome::AddressConflict {
                    return Ok(outcome);
                }
                self.run_hook().await;
                Ok(if self.inner.read_fence(space_id).await? == Some(fence) {
                    FencedWriteOutcome::AddressConflict
                } else {
                    FencedWriteOutcome::FenceMismatch
                })
            }
            Behavior::AfterQuery => {
                self.inner
                    .write_fenced(space_id, address, expected_version, value, fence)
                    .await
            }
            Behavior::LoseFence => Ok(FencedWriteOutcome::FenceMismatch),
        }
    }
}

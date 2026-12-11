/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::ConditionalWriteError;
use agentbus_api::ConditionalWriteResult;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::WriteFence;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use bytes::Bytes;

use super::map_error;

/// Maps errors from the fenced write of the caller's value. A conflict becomes
/// `AmbiguousWrite`: the backend client may have retried internally, and an
/// earlier attempt may have committed.
fn map_write_error(error: ConditionalWriteError, address: u64) -> WriteOnceError {
    match error {
        ConditionalWriteError::TransactionConflict(_) => WriteOnceError::AmbiguousWrite(address),
        error => map_error(error),
    }
}

pub(super) struct View<C> {
    space_id: Rc<str>,
    inner: C,
    fence: WriteFence,
}

pub(super) enum ViewOutcome<T> {
    Success(T),
    Fenced,
}

impl<C: FencedConditionalWriteSpace + Clone> View<C> {
    pub(super) fn new(inner: C, space_id: Rc<str>, fence: WriteFence) -> Self {
        Self {
            inner,
            space_id,
            fence,
        }
    }

    pub(super) async fn write(
        &self,
        address: u64,
        value: Bytes,
    ) -> WriteOnceResult<ViewOutcome<()>> {
        let outcome = self
            .inner
            .clone()
            .write_fenced(&self.space_id, address, None, value, &self.fence.version)
            .await
            .map_err(|error| map_write_error(error, address))?;
        match outcome {
            FencedWriteOutcome::Written(_) => Ok(ViewOutcome::Success(())),
            FencedWriteOutcome::FenceMismatch => Ok(ViewOutcome::Fenced),
            FencedWriteOutcome::AddressConflict => {
                Err(WriteOnceError::AddressAlreadyExists(address))
            }
        }
    }

    pub(super) async fn read(&self, address: u64) -> WriteOnceResult<ViewOutcome<Option<Bytes>>> {
        self.query(async |inner| {
            inner
                .read(&self.space_id, address)
                .await
                .map(|stored| stored.map(|entry| entry.value))
        })
        .await
    }

    pub(super) async fn tail(&self, window_size: u64) -> WriteOnceResult<ViewOutcome<u64>> {
        self.query(async |inner| inner.tail(&self.space_id, window_size).await)
            .await
    }

    async fn query<T>(
        &self,
        operation: impl AsyncFnOnce(&C) -> ConditionalWriteResult<T>,
    ) -> WriteOnceResult<ViewOutcome<T>> {
        let value = operation(&self.inner).await.map_err(map_error)?;
        // A matching version covers the whole query because versions never repeat.
        let current = self
            .inner
            .read_fence(&self.space_id)
            .await
            .map_err(map_error)?;
        Ok(match current {
            Some(fence) if fence.version == self.fence.version => ViewOutcome::Success(value),
            _ => ViewOutcome::Fenced,
        })
    }
}

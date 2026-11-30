/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Storage that fails in fixed ways, for V1 engine tests.

use bytes::Bytes;

use crate::Storage;
use crate::StorageError;
use crate::StorageResult;

pub(crate) enum FaultyStorage {
    GetTimeout,
    PutUnavailable,
    PutConflict,
    RejectPut,
}

#[async_trait::async_trait(?Send)]
impl Storage for FaultyStorage {
    async fn get(&self, _key: &str) -> StorageResult<Option<(Bytes, i64)>> {
        match self {
            Self::GetTimeout => Err(StorageError::Timeout(anyhow::anyhow!("get timed out"))),
            Self::PutUnavailable | Self::PutConflict | Self::RejectPut => Ok(None),
        }
    }

    async fn put(
        &self,
        _key: &str,
        _value: Bytes,
        _expected: Option<i64>,
        _new_position: i64,
    ) -> StorageResult<bool> {
        match self {
            Self::GetTimeout => Ok(true),
            Self::PutUnavailable => Err(StorageError::BackendUnavailable(anyhow::anyhow!(
                "put unavailable"
            ))),
            Self::PutConflict => Err(StorageError::TransactionConflict(anyhow::anyhow!(
                "put conflicted"
            ))),
            Self::RejectPut => Ok(false),
        }
    }

    async fn put_if_newer(
        &self,
        key: &str,
        value: Bytes,
        new_position: i64,
    ) -> StorageResult<bool> {
        if new_position < 0 {
            return Err(StorageError::InvalidPosition(new_position));
        }
        self.put(key, value, None, new_position).await
    }
}

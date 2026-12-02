/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::TailResult;
use agentbus_api::TailableSpace;
use agentbus_api::WriteOnceResult;
use agentbus_api::WriteOnceSpace;
use bytes::Bytes;

use crate::FencedWriteOnceSpace;
use crate::WriteOnceSpaceAdapter;

/// The write-once space over `C` that the `enable_fenced_write_once_space`
/// feature flag selects. Both store data the same way, so servers with and
/// without the flag can share spaces.
///
/// TODO: remove once the flag is on everywhere, and construct
/// [`FencedWriteOnceSpace`] directly.
pub enum FlaggedWriteOnceSpace<C> {
    Plain(WriteOnceSpaceAdapter<C>),
    Fenced(FencedWriteOnceSpace<C>),
}

impl<C> FlaggedWriteOnceSpace<C> {
    pub fn from_feature_flags<E: Environment>(inner: C, environment: Rc<E>) -> Self {
        if environment.feature_flags().enable_fenced_write_once_space {
            Self::Fenced(FencedWriteOnceSpace::new(inner))
        } else {
            Self::Plain(WriteOnceSpaceAdapter::new(inner))
        }
    }
}

impl<C: Clone> Clone for FlaggedWriteOnceSpace<C> {
    fn clone(&self) -> Self {
        match self {
            Self::Plain(space) => Self::Plain(space.clone()),
            Self::Fenced(space) => Self::Fenced(space.clone()),
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone + 'static> TailableSpace for FlaggedWriteOnceSpace<C> {
    async fn tail(&self, space_id: &str, window_size: u64) -> TailResult<u64> {
        match self {
            Self::Plain(space) => space.tail(space_id, window_size).await,
            Self::Fenced(space) => space.tail(space_id, window_size).await,
        }
    }
}

impl<C: FencedConditionalWriteSpace + Clone + 'static> WriteOnceSpace for FlaggedWriteOnceSpace<C> {
    async fn write(&mut self, space_id: &str, address: u64, value: Bytes) -> WriteOnceResult<()> {
        match self {
            Self::Plain(space) => space.write(space_id, address, value).await,
            Self::Fenced(space) => space.write(space_id, address, value).await,
        }
    }

    async fn read(&self, space_id: &str, address: u64) -> WriteOnceResult<Option<Bytes>> {
        match self {
            Self::Plain(space) => space.read(space_id, address).await,
            Self::Fenced(space) => space.read(space_id, address).await,
        }
    }
}

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use agentbus_api::FencedSpaceId;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteCacheResult;
use bytes::Bytes;
use futures::future::join_all;

const SEPARATOR: char = ',';

/// Chain replication over fixed, distinct cache replicas, ordered from head
/// to tail. A write goes to each replica in order and is acknowledged once the
/// tail accepts it. Flushes and seals go to the tail alone.
///
/// Every acknowledged entry is in the tail, so a `flush` of the tail persists
/// it. A sealing `flush` stops the tail from accepting entries, so no write
/// can be acknowledged afterwards. Entries that reach earlier replicas but not
/// the tail are never acknowledged and never persisted.
///
/// A tenure's id lists its replicas' tenure ids in chain order, so `create`
/// needs every replica. Replica membership must survive client restarts and
/// endpoint changes.
#[derive(Clone)]
pub struct ChainedWriteCache<C> {
    replicas: Vec<C>,
}

impl<C> ChainedWriteCache<C> {
    pub fn try_new(replicas: Vec<C>) -> anyhow::Result<Self> {
        anyhow::ensure!(!replicas.is_empty(), "a cache chain needs replicas");
        Ok(Self { replicas })
    }

    /// The replicas' tenure ids that `id` lists, or
    /// [`WriteCacheError::NotFound`] if `id` is not one of this chain's.
    fn replica_ids(&self, id: &WriteCacheId) -> WriteCacheResult<Vec<WriteCacheId>> {
        let ids: Vec<_> =
            id.0.split(SEPARATOR)
                .map(|id| WriteCacheId(id.to_owned()))
                .collect();
        if ids.len() != self.replicas.len() {
            return Err(WriteCacheError::NotFound);
        }
        Ok(ids)
    }

    fn tail(&self, id: &WriteCacheId) -> WriteCacheResult<(&C, WriteCacheId)> {
        let mut ids = self.replica_ids(id)?;
        let tail_id = ids.pop().expect("a chain has replicas");
        let tail = self.replicas.last().expect("a chain has replicas");
        Ok((tail, tail_id))
    }
}

impl<C: WriteCache> WriteCache for ChainedWriteCache<C> {
    async fn create(&self) -> WriteCacheResult<WriteCacheId> {
        let created = join_all(self.replicas.iter().map(|replica| replica.create())).await;
        if created
            .iter()
            .all(|id| id.as_ref().is_ok_and(|id| !id.0.contains(SEPARATOR)))
        {
            let ids: Vec<_> = created.into_iter().flatten().map(|id| id.0).collect();
            return Ok(WriteCacheId(ids.join(&SEPARATOR.to_string())));
        }
        join_all(
            self.replicas
                .iter()
                .zip(&created)
                .filter_map(|(replica, id)| Some(replica.delete(id.as_ref().ok()?))),
        )
        .await;
        Err(created
            .into_iter()
            .find_map(Result::err)
            .unwrap_or_else(|| {
                WriteCacheError::Internal(anyhow::anyhow!(
                    "replica tenure ids must not contain {SEPARATOR:?}"
                ))
            }))
    }

    async fn write(
        &mut self,
        id: &WriteCacheId,
        target: &FencedSpaceId,
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()> {
        let ids = self.replica_ids(id)?;
        for (replica, id) in self.replicas.iter_mut().zip(&ids) {
            replica.write(id, target, address, value.clone()).await?;
        }
        Ok(())
    }

    async fn flush(&self, id: &WriteCacheId, seal: bool) -> WriteCacheResult<()> {
        let (tail, tail_id) = self.tail(id)?;
        tail.flush(&tail_id, seal).await
    }

    /// Deletes the tenure from every replica.
    async fn delete(&self, id: &WriteCacheId) -> WriteCacheResult<()> {
        let Ok(ids) = self.replica_ids(id) else {
            return Ok(());
        };
        join_all(
            self.replicas
                .iter()
                .zip(&ids)
                .map(|(replica, id)| replica.delete(id)),
        )
        .await
        .into_iter()
        .collect()
    }
}

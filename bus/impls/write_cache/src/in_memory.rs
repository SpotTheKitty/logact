/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::rc::Rc;

use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedSpaceId;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteCacheResult;
use bytes::Bytes;

use crate::persist_all;

#[derive(Default)]
struct Tenure {
    sealed: bool,
    /// Each entry with its fence version, keyed by space and address.
    pending: BTreeMap<(String, u64), (FenceVersion, Bytes)>,
}

/// Shared volatile tenure storage, retained across cache replica recreation.
/// Ids are random, so storage that is dropped and recreated never reuses one.
#[derive(Clone)]
pub struct InMemoryWriteCacheStorage {
    tenures: Rc<RefCell<HashMap<WriteCacheId, Tenure>>>,
    random_id: Rc<dyn Fn() -> WriteCacheId>,
}
impl InMemoryWriteCacheStorage {
    pub fn new<E: Environment + 'static>(environment: Rc<E>) -> Self {
        Self {
            tenures: Rc::default(),
            random_id: Rc::new(move || WriteCacheId::random(&*environment)),
        }
    }
}

/// A local cache that persists entries into `backing` with
/// [`persist_all`]. Clones share storage and backing.
#[derive(Clone)]
pub struct InMemoryWriteCache<C> {
    storage: InMemoryWriteCacheStorage,
    backing: C,
}
impl<C> InMemoryWriteCache<C> {
    pub fn new(storage: InMemoryWriteCacheStorage, backing: C) -> Self {
        Self { storage, backing }
    }
}

impl<C: FencedConditionalWriteSpace + Clone> WriteCache for InMemoryWriteCache<C> {
    async fn create(&self) -> WriteCacheResult<WriteCacheId> {
        let id = (self.storage.random_id)();
        self.storage
            .tenures
            .borrow_mut()
            .insert(id.clone(), Tenure::default());
        Ok(id)
    }
    async fn write(
        &mut self,
        id: &WriteCacheId,
        target: &FencedSpaceId,
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()> {
        let mut tenures = self.storage.tenures.borrow_mut();
        let Some(tenure) = tenures.get_mut(id) else {
            return Err(WriteCacheError::NotFound);
        };
        if tenure.sealed {
            return Err(WriteCacheError::Sealed);
        }
        tenure.pending.insert(
            (target.space_id.clone(), address),
            (target.fence_version.clone(), value),
        );
        Ok(())
    }
    async fn flush(&self, id: &WriteCacheId, seal: bool) -> WriteCacheResult<()> {
        let entries: Vec<_> = match self.storage.tenures.borrow_mut().get_mut(id) {
            None => return Err(WriteCacheError::NotFound),
            Some(tenure) => {
                tenure.sealed |= seal;
                tenure
                    .pending
                    .iter()
                    .map(|((space_id, address), (fence_version, value))| {
                        let target = FencedSpaceId {
                            space_id: space_id.clone(),
                            fence_version: fence_version.clone(),
                        };
                        (target, *address, value.clone())
                    })
                    .collect()
            }
        };
        persist_all(&self.backing, entries, |target, address, value| {
            if let Some(tenure) = self.storage.tenures.borrow_mut().get_mut(id) {
                let key = (target.space_id, address);
                if tenure.pending.get(&key) == Some(&(target.fence_version, value)) {
                    tenure.pending.remove(&key);
                }
            }
            std::future::ready(Ok(()))
        })
        .await
    }
    async fn delete(&self, id: &WriteCacheId) -> WriteCacheResult<()> {
        self.storage.tenures.borrow_mut().remove(id);
        Ok(())
    }
}

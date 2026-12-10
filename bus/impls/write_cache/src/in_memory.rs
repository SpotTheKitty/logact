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
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteCacheResult;
use agentbus_api::WriteFence;
use bytes::Bytes;

use crate::persist_all;

#[derive(Default)]
struct Tenure {
    sealed: bool,
    pending: BTreeMap<u64, Bytes>,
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
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()> {
        match self.storage.tenures.borrow_mut().get_mut(id) {
            None => Err(WriteCacheError::NotFound),
            Some(tenure) if tenure.sealed => Err(WriteCacheError::Sealed),
            Some(tenure) => {
                tenure.pending.insert(address, value);
                Ok(())
            }
        }
    }
    async fn flush(
        &self,
        id: &WriteCacheId,
        space_id: &str,
        fence: &WriteFence,
        seal: bool,
    ) -> WriteCacheResult<()> {
        let entries = match self.storage.tenures.borrow_mut().get_mut(id) {
            Some(tenure) => {
                tenure.sealed |= seal;
                tenure.pending.clone()
            }
            None => return Err(WriteCacheError::NotFound),
        };
        persist_all(&self.backing, space_id, fence, entries, |address, value| {
            if let Some(tenure) = self.storage.tenures.borrow_mut().get_mut(id)
                && tenure.pending.get(&address) == Some(&value)
            {
                tenure.pending.remove(&address);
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

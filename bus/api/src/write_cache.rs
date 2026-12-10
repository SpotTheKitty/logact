/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Acknowledged write buffers for values chosen by the application.

use bytes::Bytes;
use rand::RngExt as _;
use thiserror::Error;

use crate::Environment;
use crate::WriteFence;

/// Names one writer's tenure in a write cache. The cache mints it, so a
/// delayed or repeated `create` only yields an id that no fence names.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct WriteCacheId(pub String);

impl WriteCacheId {
    /// A new random id from `environment`'s rng.
    pub fn random(environment: &impl Environment) -> Self {
        let id: u128 = environment.with_rng(|rng| rng.random());
        Self(format!("{id:032x}"))
    }
}

#[derive(Debug, Error)]
pub enum WriteCacheError {
    #[error("write cache timeout")]
    Timeout(#[source] anyhow::Error),
    #[error("write cache unavailable")]
    Unavailable(#[source] anyhow::Error),
    #[error("write cache internal error")]
    Internal(#[source] anyhow::Error),
    /// The tenure was sealed, so its writer has been replaced. The cache did
    /// not accept the entry.
    #[error("write cache tenure sealed")]
    Sealed,
    /// The fence was replaced in backing storage before these entries were
    /// persisted, so they can never be persisted under it.
    #[error("write cache fence already replaced")]
    AlreadyFenced(#[source] anyhow::Error),
    /// The cache has no record of the id: it was deleted, or the cache lost
    /// it along with any entries it held.
    #[error("write cache tenure not found")]
    NotFound,
}
pub type WriteCacheResult<T> = Result<T, WriteCacheError>;

/// Where a tenure's entries are persisted: the space, and the fence that
/// names the tenure. The fence only exists once it names the tenure's id, so
/// the cache learns the target from writes rather than from `create`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FencedSpaceId {
    pub space_id: String,
    pub fence: WriteFence,
}

/// A buffer of acknowledged writes, one per writer's tenure on a space. A
/// writer creates a tenure, names its id in the fence it stores, and writes
/// entries under the id with that space and fence as their target. The cache
/// keeps each entry's target with it, so anyone holding the id, including the
/// cache itself, can persist the entries. Ids never repeat, so one cache can
/// serve many spaces and writers.
///
/// The application chooses one value per tenure, space and address, including
/// retries, names the same fence in every write of a tenure to a space, and
/// writes only addresses that are empty in backing storage under that fence.
/// Implementations do not enforce these invariants; an entry that breaks the
/// last is never persisted. Acknowledgment means the buffer
/// accepted the entry; errors and cancellation may also have accepted it.
/// Durability depends on the cache's storage.
pub trait WriteCache {
    /// Starts an open tenure and returns its new id.
    fn create(&self) -> impl Future<Output = WriteCacheResult<WriteCacheId>>;

    /// Buffers `value` at `address` under `id`, to be persisted into
    /// `target`'s space under its fence. The entry keeps its target, so the
    /// cache can later persist it without the caller naming it again. Fails
    /// with [`WriteCacheError::Sealed`] once `id` is sealed, and with
    /// [`WriteCacheError::NotFound`] if the cache has no record of it.
    fn write(
        &mut self,
        id: &WriteCacheId,
        target: &FencedSpaceId,
        address: u64,
        value: Bytes,
    ) -> impl Future<Output = WriteCacheResult<()>>;

    /// Persist every entry of `id` acknowledged before this call into the
    /// target its write named, in any order. A tenure without entries has
    /// nothing to persist. Concurrent writes may be included. An entry that
    /// cannot be persisted stays pending and fails the flush without stopping
    /// the others, so until a flush succeeds, persisted addresses can lie
    /// above an unpersisted one. Fails with
    /// [`WriteCacheError::AlreadyFenced`] if the fence was replaced before an
    /// entry was persisted, and with [`WriteCacheError::NotFound`] if the
    /// cache has no record of `id`.
    ///
    /// With `seal`, first refuse entries of `id` from now on with
    /// [`WriteCacheError::Sealed`]; sealing is permanent and repeating it is
    /// harmless. A writer taking a space over seals the tenure its
    /// predecessor's fence names before replacing that fence, so the
    /// predecessor cannot acknowledge an entry that the takeover does not
    /// persist. Implementations must make each `write`'s seal check and insert
    /// atomic with respect to sealing: every write under `id` that succeeds,
    /// even concurrently with a sealing flush, is persisted before that flush
    /// succeeds.
    fn flush(&self, id: &WriteCacheId, seal: bool) -> impl Future<Output = WriteCacheResult<()>>;

    /// Forget `id` and any entries it still holds. Deleting an unknown id
    /// succeeds. Delete a tenure only once no fence names it.
    fn delete(&self, id: &WriteCacheId) -> impl Future<Output = WriteCacheResult<()>>;
}

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::Duration;

use agentbus_api::ConditionalWriteError;
use agentbus_api::ConditionalWriteResult;
use agentbus_api::ConditionalWriteSpace;
use agentbus_api::Environment;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::Tail;
use agentbus_api::TtlCheck;
use agentbus_api::UnsafeWallTime;
use agentbus_api::Version;
use agentbus_api::VersionedValue;
use agentbus_api::WallClockTtl;
use agentbus_api::WriteFence;
use bytes::Bytes;
use rand::RngExt as _;

/// In-memory implementation of a conditional write space.
///
/// All clones share the same underlying state. With a TTL, each successful write
/// expires that long after it is stored, by the environment's unsafe wall clock.
/// By default its version expires too, allowing the address to be reclaimed.
/// With metadata retention, expired payloads return `DataExpired` while their
/// versions continue to protect occupied addresses and determine the tail.
///
/// Each successful write gets a random version from the environment, so
/// versions are unordered and callers can rely only on comparing them for
/// equality.
#[derive(Clone)]
pub struct InMemoryConditionalWriteSpace {
    state: Rc<RefCell<HashMap<String, HashMap<u64, Entry>>>>,
    fences: Rc<RefCell<HashMap<String, Entry>>>,
    payload_ttl: Option<WallClockTtl>,
    metadata_ttl: Option<WallClockTtl>,
    window_size: NonZeroU64,
    random_version: Rc<dyn Fn() -> Version>,
}

struct Entry {
    value: VersionedValue,
    payload_written_at: Option<UnsafeWallTime>,
    metadata_written_at: Option<UnsafeWallTime>,
}

impl Entry {
    fn is_metadata_live(&self, check: Option<TtlCheck>) -> bool {
        Self::is_live(self.metadata_written_at, check)
    }

    fn is_payload_live(&self, check: Option<TtlCheck>) -> bool {
        Self::is_live(self.payload_written_at, check)
    }

    fn is_live(written_at: Option<UnsafeWallTime>, check: Option<TtlCheck>) -> bool {
        match (written_at, check) {
            (Some(written_at), Some(check)) => check.is_live(written_at),
            _ => true,
        }
    }
}

/// Whether `expected` describes `existing`, counting an expired entry as absent:
/// `None` matches an absent or expired entry; `Some(v)` matches a live entry at
/// version `v`.
fn is_version_match_and_alive(
    existing: Option<&Entry>,
    check: Option<TtlCheck>,
    expected: Option<&Version>,
) -> bool {
    let existing = existing.filter(|entry| entry.is_metadata_live(check));
    match (expected, existing) {
        (None, None) => true,
        (Some(expected), Some(actual)) => *expected == actual.value.version,
        _ => false,
    }
}

impl InMemoryConditionalWriteSpace {
    pub fn new<E: Environment + 'static>(environment: Rc<E>, window_size: NonZeroU64) -> Self {
        Self {
            state: Rc::new(RefCell::new(HashMap::new())),
            fences: Rc::new(RefCell::new(HashMap::new())),
            payload_ttl: None,
            metadata_ttl: None,
            window_size,
            random_version: Rc::new(move || {
                let version: u64 = environment.with_rng(|rng| rng.random());
                Version(Bytes::copy_from_slice(&version.to_be_bytes()))
            }),
        }
    }

    /// Expire each successful write `ttl` after it is stored.
    pub fn with_ttl<E: Environment + 'static>(
        environment: Rc<E>,
        ttl: Duration,
        window_size: NonZeroU64,
    ) -> Self {
        let ttl = WallClockTtl::new(environment.clone(), ttl);
        Self {
            payload_ttl: Some(ttl.clone()),
            metadata_ttl: Some(ttl),
            ..Self::new(environment, window_size)
        }
    }

    /// Retain entry versions and both parts of the metadata-only fence,
    /// while payloads keep their TTL.
    pub fn with_metadata_keys_without_ttl(mut self, enabled: bool) -> Self {
        self.metadata_ttl = if enabled {
            None
        } else {
            self.payload_ttl.clone()
        };
        self
    }

    fn check(&self) -> Option<TtlCheck> {
        self.payload_ttl.as_ref().map(WallClockTtl::check)
    }

    fn metadata_check(&self) -> Option<TtlCheck> {
        self.metadata_ttl.as_ref().map(WallClockTtl::check)
    }

    fn new_entry(
        &self,
        value: Bytes,
        payload_check: Option<TtlCheck>,
        metadata_check: Option<TtlCheck>,
    ) -> Entry {
        Entry {
            value: VersionedValue {
                version: (self.random_version)(),
                value,
            },
            payload_written_at: payload_check.map(|check| check.now()),
            metadata_written_at: metadata_check.map(|check| check.now()),
        }
    }
}

impl ConditionalWriteSpace for InMemoryConditionalWriteSpace {
    fn window_size(&self) -> NonZeroU64 {
        self.window_size
    }

    async fn tail(&self, space_id: &str) -> ConditionalWriteResult<Tail> {
        let check = self.check();
        let state = self.state.borrow();
        let Some(space) = state.get(space_id) else {
            return Ok(Tail::default());
        };
        let is_live = |address: &u64| {
            space
                .get(address)
                .is_some_and(|entry| entry.is_metadata_live(check))
        };

        let Some(highest_written) = space.keys().copied().filter(is_live).max() else {
            return Ok(Tail::default());
        };
        let window_start = highest_written.saturating_sub(self.window_size.get() - 1);
        let written = space
            .keys()
            .copied()
            .filter(|address| *address >= window_start)
            .filter(is_live)
            .collect();
        Tail::from_written_addresses(written, self.window_size)
            .map_err(ConditionalWriteError::InternalError)
    }

    async fn write(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<Version>> {
        let check = self.check();
        let mut state = self.state.borrow_mut();
        let space = state.entry(space_id.to_string()).or_default();
        if !is_version_match_and_alive(space.get(&address), check, expected_version.as_ref()) {
            return Ok(None);
        }
        let entry = self.new_entry(value, check, self.metadata_check());
        let version = entry.value.version.clone();
        space.insert(address, entry);
        Ok(Some(version))
    }

    async fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> ConditionalWriteResult<Option<VersionedValue>> {
        let check = self.check();
        let state = self.state.borrow();
        let Some(entry) = state
            .get(space_id)
            .and_then(|space| space.get(&address))
            .filter(|entry| entry.is_metadata_live(check))
        else {
            return Ok(None);
        };
        if !entry.is_payload_live(check) {
            return Err(ConditionalWriteError::DataExpired(address));
        }
        Ok(Some(entry.value.clone()))
    }
}

impl FencedConditionalWriteSpace for InMemoryConditionalWriteSpace {
    async fn read_fence(&self, space_id: &str) -> ConditionalWriteResult<Option<WriteFence>> {
        let check = self.check();
        Ok(self
            .fences
            .borrow()
            .get(space_id)
            .filter(|entry| entry.is_metadata_live(check))
            .map(|entry| WriteFence {
                version: FenceVersion(entry.value.version.clone()),
                value: entry.value.value.clone(),
            }))
    }

    async fn write_fence(
        &mut self,
        space_id: &str,
        expected_version: Option<FenceVersion>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<WriteFence>> {
        let check = self.check();
        let mut fences = self.fences.borrow_mut();
        let expected = expected_version.as_ref().map(|version| &version.0);
        if !is_version_match_and_alive(fences.get(space_id), check, expected) {
            return Ok(None);
        }
        let metadata_check = self.metadata_check();
        let entry = self.new_entry(value, metadata_check, metadata_check);
        let fence = WriteFence {
            version: FenceVersion(entry.value.version.clone()),
            value: entry.value.value.clone(),
        };
        fences.insert(space_id.to_owned(), entry);
        Ok(Some(fence))
    }

    async fn write_fenced(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
        fence_version: &FenceVersion,
    ) -> ConditionalWriteResult<FencedWriteOutcome> {
        let check = self.check();
        let holds_fence = self.fences.borrow().get(space_id).is_some_and(|entry| {
            entry.is_metadata_live(check) && entry.value.version == fence_version.0
        });
        if !holds_fence {
            return Ok(FencedWriteOutcome::FenceMismatch);
        }
        let mut state = self.state.borrow_mut();
        let space = state.entry(space_id.to_owned()).or_default();
        if !is_version_match_and_alive(space.get(&address), check, expected_version.as_ref()) {
            return Ok(FencedWriteOutcome::AddressConflict);
        }
        let entry = self.new_entry(value, check, self.metadata_check());
        let version = entry.value.version.clone();
        space.insert(address, entry);
        Ok(FencedWriteOutcome::Written(version))
    }
}

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::collections::HashMap;
use std::num::NonZeroU64;

use agentbus_api::Tail;
use agentbus_api::TtlCheck;
use agentbus_api::UnsafeWallTime;
use agentbus_api::WriteOnceError;
use agentbus_api::WriteOnceResult;
use bytes::Bytes;

/// In-memory state for a write-once address space.
///
/// Uses a nested HashMap internally. Each (space_id, address) pair can only be
/// written once; subsequent writes return `WriteOnceError::AddressAlreadyExists`.
/// Payloads and address occupancy have independent lifetimes. An expired
/// payload with retained metadata returns `DataExpired` and remains occupied.
#[derive(Default)]
pub struct InMemoryWriteOnceSpaceState {
    spaces: HashMap<String, HashMap<u64, Entry>>,
}

struct Entry {
    value: Bytes,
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

pub(super) struct EntryTtlChecks {
    pub payload: Option<TtlCheck>,
    pub metadata: Option<TtlCheck>,
}

impl InMemoryWriteOnceSpaceState {
    pub fn new() -> Self {
        Self {
            spaces: HashMap::new(),
        }
    }

    pub fn write(
        &mut self,
        space_id: &str,
        address: u64,
        value: Bytes,
        checks: EntryTtlChecks,
    ) -> WriteOnceResult<()> {
        let space = self.spaces.entry(space_id.to_string()).or_default();
        if space
            .get(&address)
            .is_some_and(|entry| entry.is_metadata_live(checks.payload))
        {
            return Err(WriteOnceError::AddressAlreadyExists(address));
        }
        space.insert(
            address,
            Entry {
                value,
                payload_written_at: checks.payload.map(|check| check.now()),
                metadata_written_at: checks.metadata.map(|check| check.now()),
            },
        );
        Ok(())
    }

    pub fn read(
        &self,
        space_id: &str,
        address: u64,
        check: Option<TtlCheck>,
    ) -> WriteOnceResult<Option<Bytes>> {
        let Some(entry) = self
            .spaces
            .get(space_id)
            .and_then(|space| space.get(&address))
            .filter(|entry| entry.is_metadata_live(check))
        else {
            return Ok(None);
        };
        if !entry.is_payload_live(check) {
            return Err(WriteOnceError::DataExpired(address));
        }
        Ok(Some(entry.value.clone()))
    }

    pub fn tail(
        &self,
        space_id: &str,
        window_size: NonZeroU64,
        check: Option<TtlCheck>,
    ) -> WriteOnceResult<Tail> {
        let Some(space) = self.spaces.get(space_id) else {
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
        let window_start = highest_written.saturating_sub(window_size.get() - 1);
        let written = space
            .keys()
            .copied()
            .filter(|address| *address >= window_start)
            .filter(is_live)
            .collect();
        Tail::from_written_addresses(written, window_size).map_err(WriteOnceError::InternalError)
    }
}

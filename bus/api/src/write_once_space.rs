/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Write-Once Address Space API
//!
//! Defines a trait for an address space where each address can only be written once.
//! Subsequent writes to the same address return an error.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use thiserror::Error;

/// Error type for write-once address space operations
#[derive(Error, Debug)]
pub enum WriteOnceError {
    /// The address was written, but its payload expired while its version remains.
    #[error("data expired at address {0}")]
    DataExpired(u64),
    #[error("address already exists: {0}")]
    AddressAlreadyExists(u64),
    /// The write's outcome is unknown: the address may hold this write's value,
    /// another write's value, or no value. A caller that needs to know reads the
    /// address back and identifies its write by content.
    #[error("write outcome unknown at address {0}")]
    AmbiguousWrite(u64),
    #[error("timeout")]
    Timeout(#[source] anyhow::Error),
    #[error("backend unavailable")]
    BackendUnavailable(#[source] anyhow::Error),
    #[error("internal error")]
    InternalError(#[source] anyhow::Error),
}

/// Result type alias for write-once operations
pub type WriteOnceResult<T> = std::result::Result<T, WriteOnceError>;

/// The contiguous tail and the written addresses beyond it.
///
/// # Example
///
/// The brackets mark a four-slot tail window.
///
/// ```text
/// address   0 1 2 3 4 5   6 7 8 9   10 11
/// data      x x x x x x [ - x - x ]  -  -
///                         ^
///                         contiguous_tail = 6
///
/// written_after_tail = {7, 9}
///
/// x = written
/// - = unwritten
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tail {
    /// The first unwritten address in or immediately after the tail window.
    /// Zero when the space is empty.
    pub contiguous_tail: u64,

    /// All written addresses observed after `contiguous_tail`.
    /// Each lies in `[t + 1, t + (w - 1)]`, with `t = contiguous_tail`
    /// and `w = window_size()`.
    pub written_after_tail: BTreeSet<u64>,
}

/// A write-once address space where each address can only be written to once.
///
/// Implementations provide storage where:
/// - `write` succeeds only if the address is empty
/// - `write` fails with `AddressAlreadyExists` if the address has a value
/// - `read` returns the value at an address, or an error if the read fails
///
/// The `space_id` parameter allows a single implementation to handle multiple
/// logical spaces. Implementations route operations based on space_id.
///
/// [`Self::tail`] relies on the following window assumption.
///
/// # Window assumption
///
/// Before issuing a write at address `a`, writers sharing a space with window
/// size `w` must ensure every address at least `w` slots below `a` has already
/// been written.
pub trait WriteOnceSpace {
    /// Write a value to the given address within a space.
    ///
    /// Returns `Ok(())` if the write succeeds (address was empty).
    /// Returns `Err(WriteOnceError::AddressAlreadyExists)` if the address already has a value.
    fn write(
        &mut self,
        space_id: &str,
        address: u64,
        value: Bytes,
    ) -> impl std::future::Future<Output = WriteOnceResult<()>>;

    /// Read the value at the given address within a space.
    ///
    /// Returns `Ok(Some(value))` if the address has a value.
    /// Returns `Ok(None)` if the address is empty.
    /// Returns `DataExpired` if the address remains occupied after its payload expires.
    /// Returns `Err` if the backend read fails.
    fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> impl std::future::Future<Output = WriteOnceResult<Option<Bytes>>>;

    /// The configured window size for the [window assumption](Self#window-assumption).
    fn window_size(&self) -> NonZeroU64;

    /// Returns the contiguous tail and the written addresses beyond it.
    /// See [`Tail`] for an example.
    ///
    /// The contiguous tail is the first unwritten address after the written
    /// prefix. The [window assumption](Self#window-assumption) lets the
    /// implementation scan only the [`Self::window_size`] addresses ending at
    /// the highest written address.
    ///
    /// Addresses whose occupancy metadata expires count as unwritten; expiring
    /// only a payload leaves its address written. A window of 1 returns the
    /// highest surviving address plus one, or 0 if none survive; it does not recover an
    /// expired history's high-water mark. Larger windows can return a hole within
    /// the window, including one left by TTL expiry.
    ///
    /// This is not strongly consistent / linearizable; it only has to correspond
    /// to an unordered, non-atomic scan of the space that occurs within the
    /// linearization span.
    fn tail(&self, space_id: &str) -> impl std::future::Future<Output = WriteOnceResult<Tail>>;
}

impl Tail {
    /// Compute the tail from the written addresses in the window ending at
    /// the highest written address.
    pub fn from_written_addresses(
        mut written: BTreeSet<u64>,
        window_size: NonZeroU64,
    ) -> anyhow::Result<Self> {
        let Some(&highest_written) = written.last() else {
            return Ok(Self::default());
        };
        let window_start = highest_written.saturating_sub(window_size.get() - 1);
        let mut contiguous_tail = window_start;
        for &address in written.range(window_start..) {
            if address != contiguous_tail {
                break;
            }
            contiguous_tail = address
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("contiguous tail exceeds u64::MAX"))?;
        }
        written.retain(|address| *address > contiguous_tail);
        Ok(Self {
            contiguous_tail,
            written_after_tail: written,
        })
    }
}

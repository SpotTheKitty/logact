/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Feature flags that components read through their [`Environment`](crate::Environment).

/// Feature flags for AgentBus and commit-service components.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeatureFlags {
    /// Serialize commit intentions per bus.
    pub enable_commit_buffering: bool,
    /// Write write-once buses through `FencedWriteOnceSpace`.
    pub enable_fenced_write_once_space: bool,
    /// Retain storage metadata keys without a TTL. Enable only after the
    /// backend permits non-expiring metadata writes.
    pub enable_metadata_keys_without_ttl: bool,
    /// Give new writer fences a write cache instance of the server's configured
    /// type. Requires `enable_fenced_write_once_space`.
    pub enable_write_cache: bool,
}

impl Default for FeatureFlags {
    fn default() -> Self {
        Self {
            enable_commit_buffering: true,
            enable_fenced_write_once_space: false,
            enable_metadata_keys_without_ttl: false,
            enable_write_cache: false,
        }
    }
}

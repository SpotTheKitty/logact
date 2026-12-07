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
    /// Attach a speculative decision to the replay commit service's intentions
    /// under `ON_BY_DEFAULT` and `OFF_BY_DEFAULT`. Reading correct speculations is
    /// always on.
    pub enable_speculative_decisions: bool,
    /// Serialize commit intentions per bus.
    pub enable_commit_buffering: bool,
    /// Serve commit-service policy reads from a lease over the policy register
    /// instead of reading the register on every commit.
    pub enable_leased_policy_reads: bool,
    /// Poll the commit-service policy register in the background to renew its lease as it expires.
    pub enable_policy_lease_keepalive: bool,
    /// Write write-once buses through `FencedWriteOnceSpace`.
    pub enable_fenced_write_once_space: bool,
}

impl Default for FeatureFlags {
    fn default() -> Self {
        Self {
            enable_speculative_decisions: false,
            enable_commit_buffering: true,
            enable_leased_policy_reads: false,
            enable_policy_lease_keepalive: false,
            enable_fenced_write_once_space: false,
        }
    }
}

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

pub mod fixtures;
pub mod variants;

conformance::define_driver! {
    $,
    root = agentbus_tests,
    module = write_cache,
    scenario_mods = [registers, observability],
    fixtures = write_cache_fixtures,
    suite = write_cache,
}

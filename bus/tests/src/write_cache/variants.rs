/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[macro_export]
macro_rules! write_cache_fixtures {
    ($cb:path) => {
        $cb!([
            $crate::write_cache::fixtures::MemoryCacheFixture<
                $crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture,
            >,
            wc_memory,
            sim
        ]);
        $cb!([
            $crate::write_cache::fixtures::ChainedCacheFixture<
                $crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture,
            >,
            wc_chained_memory,
            sim
        ]);
    };
}

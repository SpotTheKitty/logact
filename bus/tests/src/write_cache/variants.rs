/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[macro_export]
macro_rules! write_cache_fixtures {
    ($cb:path $(, $ctx:tt)?) => {
        $cb!([
            $crate::write_cache::fixtures::MemoryCacheFixture<
                $crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture,
            >,
            wc_memory,
            sim
        ] $(, $ctx)?);
        $cb!([
            $crate::write_cache::fixtures::ChainedCacheFixture<
                $crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture,
            >,
            wc_chained_memory,
            sim
        ] $(, $ctx)?);
        $cb!([
            $crate::write_cache::fixtures::HybridWriteCacheFixture<
                $crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture,
            >,
            wc_hybrid_memory_chained,
            sim
        ] $(, $ctx)?);
        $cb!([
            $crate::write_cache::fixtures::ObservableWriteCacheFixture<
                $crate::write_cache::fixtures::MemoryCacheFixture<
                    $crate::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture,
                >,
            >,
            wc_observable_memory,
            sim
        ] $(, $ctx)?);
        $cb!([
            $crate::write_cache::fixtures::IntegrationMemoryCacheFixture<
                $crate::conditional_write_space::fixtures::sqlite::SqliteConditionalWriteSpaceFixture,
            >,
            wc_memory_sqlite,
            integration
        ] $(, $ctx)?);
    };
}

/// Bridge: a fenced write-once space over each write cache fixture.
#[macro_export]
macro_rules! wos_fenced_cache_bridge {
    ([$wc:ty, $sfx:ident, $kind:ident], ($cb:path)) => {
        $crate::paste::paste! {
            $cb!([
                $crate::write_once_space::fixtures::FencedWriteOnceSpaceFixture<$wc>,
                [<wos_fenced_ $sfx>],
                $kind
            ]);
        }
    };
}

/// Bridge: write-once buses over a fenced write-once space over each write
/// cache fixture, with both sequencers in the simulator and the windowed one
/// in integration.
#[macro_export]
macro_rules! bus_fenced_cache_bridge {
    ([$wc:ty, $sfx:ident, sim], ($cb:path $(, $ctx:tt)?)) => {
        $crate::paste::paste! {
            $cb!([$crate::fixtures::FencedBus<$wc>, [<bus_write_once_v2_fenced_ $sfx>], sim] $(, $ctx)?);
            $cb!([$crate::fixtures::FencedBusWindowed<$wc>, [<bus_write_once_v2_windowed_fenced_ $sfx>], sim] $(, $ctx)?);
        }
    };
    ([$wc:ty, $sfx:ident, integration], ($cb:path $(, $ctx:tt)?)) => {
        $crate::paste::paste! {
            $cb!([$crate::fixtures::FencedBusWindowed<$wc>, [<bus_write_once_fenced_ $sfx>], integration] $(, $ctx)?);
        }
    };
}

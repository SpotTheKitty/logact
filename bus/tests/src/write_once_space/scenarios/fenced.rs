/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(write_once_space_fenced_list)]
mod defs {
    //! Scenarios for fenced writers sharing conditional storage.

    use std::cell::Cell;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::Duration;

    use agentbus_api::Clock;
    use agentbus_api::ConditionalWriteSpace;
    use agentbus_api::FencedConditionalWriteSpace;
    use agentbus_api::FencedWriteOutcome;
    use agentbus_api::WriteOnceError;
    use agentbus_api::WriteOnceSpace;
    use agentbus_api::environment::Environment;
    use agentbus_conditional_write_space::MAX_ATTEMPTS;
    use anyhow::Result;
    use anyhow::ensure;
    use bytes::Bytes;

    use crate::impls::scripted_fenced_space::Behavior;
    use crate::simulator::Simulator;
    use crate::write_once_space::fixtures::ScriptedFenceFixture;
    use crate::write_once_space::fixtures::WriteOnceSpaceTestFixture;

    /// Writers take a space's fence from each other at once instead of waiting
    /// for the previous writer.
    #[scenario(sim_only)]
    pub async fn run_writers_take_over_without_waiting<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        let started = env.with_clock(|clock| clock.monotonic_time());
        let (mut first, mut second) = (fixture.create_impl(), fixture.create_impl());
        first.write("bus", 0, Bytes::from("first")).await?;
        second.write("bus", 1, Bytes::from("second")).await?;
        first.write("bus", 2, Bytes::from("first again")).await?;
        let elapsed = env
            .with_clock(|clock| clock.monotonic_time())
            .duration_since(started);
        ensure!(
            elapsed < Duration::from_millis(100),
            "three writes with two takeovers took {elapsed:?}"
        );
        for (address, value) in [(0, "first"), (1, "second"), (2, "first again")] {
            ensure!(second.read("bus", address).await? == Some(Bytes::from(value)));
        }
        Ok(())
    }

    #[scenario_for(agentbus_tests::write_once_space::fixtures::ScriptedFencedWriteOnceSpaceFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture, agentbus_tests::impls::scripted_fenced_space::AfterQuery>, suffix = wos_fenced_query, sim_only)]
    pub async fn run_queries_retry_after_a_takeover<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator> + ScriptedFenceFixture,
    {
        let reader = fixture.create_impl();
        let take_over_after_query = |space_id: &'static str| {
            let mut backing = fixture.backing();
            fixture.set_hook(async move {
                let old = backing
                    .read_fence(space_id)
                    .await
                    .expect("read the fence")
                    .expect("the query should have acquired a view");
                let new = backing
                    .write_fence(space_id, Some(old.version), Bytes::new())
                    .await
                    .expect("write the fence")
                    .expect("the competing writer should win the takeover");
                let outcome = backing
                    .write_fenced(space_id, 0, None, Bytes::from_static(b"new"), new)
                    .await
                    .expect("write under the new fence");
                assert!(matches!(outcome, FencedWriteOutcome::Written(_)));
            });
        };

        take_over_after_query("read");
        assert_eq!(
            reader.read("read", 0).await?,
            Some(Bytes::from_static(b"new"))
        );

        take_over_after_query("tail");
        assert_eq!(reader.tail("tail", 1).await?, 1);
        Ok(())
    }

    /// A writer's write is rejected because its fence is stale, and meanwhile a
    /// clone of the writer has taken a fresh fence. The writer then uses the
    /// clone's fence instead of taking the fence again.
    #[scenario_for(agentbus_tests::write_once_space::fixtures::ScriptedFencedWriteOnceSpaceFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture, agentbus_tests::impls::scripted_fenced_space::Forward>, suffix = wos_fenced_scripted, sim_only)]
    pub async fn run_clones_do_not_take_the_fence_from_each_other<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator, Impl: Clone> + ScriptedFenceFixture,
    {
        let mut writer = fixture.create_impl();
        let mut sibling = writer.clone();
        let mut other = fixture.create_impl();
        let backing = fixture.backing();

        writer.write("bus", 0, Bytes::from("a")).await?;
        other.write("bus", 1, Bytes::from("x")).await?;
        let taken = Rc::new(RefCell::new(None));
        fixture.set_hook({
            let taken = taken.clone();
            let backing = fixture.backing();
            async move {
                sibling
                    .write("bus", 2, Bytes::from("b"))
                    .await
                    .expect("the sibling's write should succeed");
                *taken.borrow_mut() = backing.read_fence("bus").await.expect("read the fence");
            }
        });
        writer.write("bus", 3, Bytes::from("c")).await?;

        let taken = taken.borrow().clone();
        ensure!(taken.is_some(), "the sibling should have taken the fence");
        ensure!(
            backing.read_fence("bus").await? == taken,
            "the writer should write under its sibling's fence, not take it over again"
        );
        Ok(())
    }

    /// A handle and its clone write a space alternately with another handle,
    /// and every write lands.
    #[scenario]
    pub async fn run_clones_and_other_writers_interleave<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Impl: Clone>,
    {
        let mut writer = fixture.create_impl();
        let mut sibling = writer.clone();
        let mut other = fixture.create_impl();
        writer.write("bus", 0, Bytes::from("a")).await?;
        other.write("bus", 1, Bytes::from("x")).await?;
        sibling.write("bus", 2, Bytes::from("b")).await?;
        writer.write("bus", 3, Bytes::from("c")).await?;
        for (address, value) in [(0, "a"), (1, "x"), (2, "b"), (3, "c")] {
            ensure!(other.read("bus", address).await? == Some(Bytes::from(value)));
        }
        Ok(())
    }

    /// A transaction conflict on the fenced write is reported as
    /// `AmbiguousWrite`, whether or not the write took effect, because the
    /// conflict may hide an earlier attempt that committed.
    #[scenario_for(agentbus_tests::write_once_space::fixtures::ScriptedFencedWriteOnceSpaceFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture, agentbus_tests::impls::scripted_fenced_space::Conflict<false>>, suffix = wos_fenced_conflict_unapplied, sim_only)]
    #[scenario_for(agentbus_tests::write_once_space::fixtures::ScriptedFencedWriteOnceSpaceFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture, agentbus_tests::impls::scripted_fenced_space::Conflict<true>>, suffix = wos_fenced_conflict_applied, sim_only)]
    pub async fn run_transaction_conflicts_have_ambiguous_write_outcomes<F>(
        fixture: &F,
    ) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator> + ScriptedFenceFixture,
    {
        let Behavior::Conflict { applied } = fixture.behavior() else {
            anyhow::bail!("this scenario needs a fixture that injects conflicts");
        };
        let mut writer = fixture.create_impl();
        let result = writer.write("bus", 7, Bytes::from("value")).await;
        ensure!(
            matches!(result, Err(WriteOnceError::AmbiguousWrite(7))),
            "a conflict should make the outcome unknown, got {result:?}"
        );
        ensure!(
            writer.read("bus", 7).await? == applied.then(|| Bytes::from("value")),
            "the address should hold the value exactly when the write applied"
        );
        Ok(())
    }

    /// A backend that reads the fence slot after a rejection may report
    /// `FenceMismatch` for a write the occupied address rejected, if the fence
    /// changed in between. The writer then takes the fence back, retries, and
    /// still reports `AddressAlreadyExists`.
    #[scenario_for(agentbus_tests::write_once_space::fixtures::ScriptedFencedWriteOnceSpaceFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture, agentbus_tests::impls::scripted_fenced_space::ReadBack>, suffix = wos_fenced_read_back, sim_only)]
    pub async fn run_a_misattributed_rejection_still_reports_the_occupied_address<F>(
        fixture: &F,
    ) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator> + ScriptedFenceFixture,
    {
        let mut writer = fixture.create_impl();
        let mut other = fixture.create_impl();
        let mut backing = fixture.backing();

        writer.write("bus", 0, Bytes::from("a")).await?;
        ensure!(
            backing
                .write("bus", 1, None, Bytes::from("plain"))
                .await?
                .is_some()
        );
        let replaced = Rc::new(Cell::new(false));
        fixture.set_hook({
            let replaced = replaced.clone();
            async move {
                other
                    .write("bus", 2, Bytes::from("x"))
                    .await
                    .expect("the other writer's write should succeed");
                replaced.set(true);
            }
        });

        let result = writer.write("bus", 1, Bytes::from("b")).await;
        ensure!(
            matches!(result, Err(WriteOnceError::AddressAlreadyExists(1))),
            "the occupied address should be reported, got {result:?}"
        );
        ensure!(
            replaced.get(),
            "the fence should have changed before the read-back"
        );
        ensure!(writer.read("bus", 1).await? == Some(Bytes::from("plain")));
        Ok(())
    }

    /// If the fence is lost before every fenced write lands, `write` gives up
    /// after `MAX_ATTEMPTS` tries with a retryable error, instead of taking the
    /// fence back forever.
    #[scenario_for(agentbus_tests::write_once_space::fixtures::ScriptedFencedWriteOnceSpaceFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture, agentbus_tests::impls::scripted_fenced_space::LoseFence>, suffix = wos_fenced_lose_fence, sim_only)]
    pub async fn run_a_write_that_keeps_losing_the_fence_gives_up<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator> + ScriptedFenceFixture,
    {
        let mut writer = fixture.create_impl();
        let result = writer.write("bus", 0, Bytes::from("value")).await;
        ensure!(
            matches!(result, Err(WriteOnceError::BackendUnavailable(_))),
            "the write should give up with a retryable error, got {result:?}"
        );
        ensure!(
            fixture.fenced_writes() == MAX_ATTEMPTS,
            "the write made {} fenced attempts, not {MAX_ATTEMPTS}",
            fixture.fenced_writes()
        );
        ensure!(writer.read("bus", 0).await?.is_none());
        Ok(())
    }

    /// Two writers write alternate addresses of one space at the same time, so
    /// each keeps taking the fence from the other. Both finish, and the only
    /// error either sees is the retryable one from giving up.
    #[scenario(sim_only, latency_ms = 20)]
    pub async fn run_contending_writers_both_finish<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        const ADDRESSES: u64 = 32;
        let writer = |parity: u64| {
            let mut space = fixture.create_impl();
            async move {
                for address in (0..ADDRESSES).filter(|address| address % 2 == parity) {
                    let value = Bytes::from(address.to_string());
                    while let Err(error) = space.write("bus", address, value.clone()).await {
                        ensure!(
                            matches!(error, WriteOnceError::BackendUnavailable(_)),
                            "unexpected error writing {address}: {error:?}"
                        );
                    }
                }
                Ok(())
            }
        };
        let (even, odd) = futures::future::join(writer(0), writer(1)).await;
        even?;
        odd?;
        let reader = fixture.create_impl();
        for address in 0..ADDRESSES {
            ensure!(reader.read("bus", address).await? == Some(Bytes::from(address.to_string())));
        }
        Ok(())
    }

    /// With a fence TTL shorter than the network latency, every fence expires
    /// before its write lands. The write must still give up quickly, with a
    /// retryable error.
    #[scenario(sim_only, ttl_ms = 1, latency_ms = 100)]
    pub async fn run_a_write_whose_fence_keeps_expiring_gives_up<F>(fixture: &F) -> Result<()>
    where
        F: WriteOnceSpaceTestFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        let started = env.with_clock(|clock| clock.monotonic_time());
        let result = fixture
            .create_impl()
            .write("bus", 0, Bytes::from("value"))
            .await;
        let elapsed = env
            .with_clock(|clock| clock.monotonic_time())
            .duration_since(started);
        ensure!(
            matches!(result, Ok(()) | Err(WriteOnceError::BackendUnavailable(_))),
            "unexpected result {result:?}"
        );
        ensure!(
            elapsed <= Duration::from_secs(2),
            "the write took {elapsed:?} to give up"
        );
        Ok(())
    }
}
pub use defs::*;

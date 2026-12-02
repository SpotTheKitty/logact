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
    use agentbus_api::WriteOnceError;
    use agentbus_api::WriteOnceSpace;
    use agentbus_api::environment::Environment;
    use anyhow::Result;
    use anyhow::ensure;
    use bytes::Bytes;

    use crate::impls::scripted_fenced_space::Behavior;
    use crate::simulator::Simulator;
    use crate::write_once_space::fixtures::ScriptedFenceFixture;
    use crate::write_once_space::fixtures::WriteOnceSpaceTestFixture;

    /// Writers take a space's fence from each other at once instead of waiting
    /// for the previous writer.
    #[scenario_for(agentbus_tests::write_once_space::fixtures::FencedWriteOnceSpaceFixture<agentbus_tests::conditional_write_space::fixtures::simtest::InMemoryConditionalWriteSpaceFixture>, suffix = wos_fenced_takeover, sim_only)]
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
}
pub use defs::*;

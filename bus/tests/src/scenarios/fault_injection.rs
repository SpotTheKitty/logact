/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Failure-injection conformance scenarios (sim-only).
//!
//! Faults are baked into the fixture (`FaultFixture<Base, Mix>`, see
//! `fixtures::simtest`) rather than the scenario body, because space-level faults
//! are injected below the bus where a scenario can't reach. Each scenario is
//! therefore pinned via `#[scenario_for]` to the fault fixtures it needs, selecting
//! both the injection layer (`Base`) and the fault mix (`Mix`):
//!
//! - single-fate tests force one fate (lost / commit-then-error / error-then-commit)
//!   and assert the resulting append/poll outcome;
//! - one-shot ambiguous-write tests cover reporting an unknown append outcome
//!   whether the write applied or not, or recovering the append (V2);
//! - permutation tests run the mixed-fault workload and assert the exact set of
//!   legal commit orderings, which differs by injection layer (16 at the bus layer,
//!   12 at the space layer, where per-client FIFO is preserved, and for V2, which
//!   writes a failed entry again, 9 plus rare ones that need a lost append).

#[conformance_macros::scenarios(agentbus_fault_injection_list)]
mod defs {
    use agent_bus_proto_rust::agent_bus::AppendRequest;
    use agent_bus_proto_rust::agent_bus::BusId;
    use agent_bus_proto_rust::agent_bus::PollRequest;
    use agentbus_api::AgentBus;
    use anyhow::Result;

    use crate::common::helpers::variant_name_to_payload;
    use crate::fault_injection_helpers::BUS_LEVEL_OUTCOMES;
    use crate::fault_injection_helpers::V2_RARE_SPACE_LEVEL_OUTCOMES;
    use crate::fault_injection_helpers::V2_SPACE_LEVEL_OUTCOMES;
    use crate::fault_injection_helpers::WINDOWED_RARE_SPACE_LEVEL_OUTCOMES;
    use crate::fault_injection_helpers::run_fault_test;
    use crate::fault_injection_helpers::run_permutations_with_faults_test;
    use crate::fixtures::AgentBusTestFixture;
    use crate::fixtures::ConformanceFixture;
    use crate::simulator::Simulator;

    // No faults: append succeeds and commits. Pinned to the bare base fault
    // fixtures (whose `SimulatorFixture::new` is zero-fault).
    #[scenario_for(agentbus_tests::BusSimpleMemory, suffix = bus_simple_memory, sim_only)]
    #[scenario_for(agentbus_tests::BusChanneledSvc, suffix = bus_channeled_svc, sim_only)]
    #[scenario_for(agentbus_tests::BusChained, suffix = bus_chained, sim_only)]
    #[scenario_for(agentbus_tests::SpaceInMemoryV2, suffix = space_in_memory_v2, sim_only)]
    #[scenario_for(agentbus_tests::SpaceInMemoryV2Windowed, suffix = space_in_memory_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::SpaceChanneledV2, suffix = space_channeled_v2, sim_only)]
    #[scenario_for(agentbus_tests::SpaceChanneledV2Windowed, suffix = space_channeled_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::SpaceCachingV2, suffix = space_caching_v2, sim_only)]
    #[scenario_for(agentbus_tests::SpaceCachingV2Windowed, suffix = space_caching_v2_windowed, sim_only)]
    pub async fn run_fi_success<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_fault_test(fixture.create_impl(), fixture.get_env(), true, true, None);
        Ok(())
    }

    pub async fn run_ambiguous_write_with_commit<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_fault_test(
            fixture.create_impl(),
            fixture.get_env(),
            false,
            true,
            Some("write outcome unknown"),
        );
        Ok(())
    }

    // V2 writes the entry again, which lands or finds the first write by its nonce.
    #[scenario_for(agentbus_tests::SpaceAmbiguousWriteEmptyV2, suffix = empty_slot_v2, sim_only)]
    #[scenario_for(agentbus_tests::SpaceAmbiguousWriteEmptyV2Windowed, suffix = empty_slot_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::SpaceAmbiguousWriteOccupiedV2, suffix = occupied_slot_v2, sim_only)]
    #[scenario_for(agentbus_tests::SpaceAmbiguousWriteOccupiedV2Windowed, suffix = occupied_slot_v2_windowed, sim_only)]
    pub async fn run_ambiguous_write_recovers<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_fault_test(fixture.create_impl(), fixture.get_env(), true, true, None);
        Ok(())
    }

    /// Two buses race to append over a shared space where each one's first write
    /// is ambiguous and lost. One rewrite lands; the other finds the position
    /// written, reads back another append's nonce, and appends at the next
    /// position. Each append lands once, and each entry's `retry_count` counts the
    /// writes its append made before the one that stored it.
    #[scenario_for(agentbus_tests::SpaceAmbiguousWriteEmptyV2, suffix = empty_slot_v2, sim_only)]
    #[scenario_for(agentbus_tests::SpaceAmbiguousWriteEmptyV2Windowed, suffix = empty_slot_v2_windowed, sim_only)]
    pub async fn run_ambiguous_write_racing_another_append<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        let bus_id = BusId {
            agent_bus_id: "race".to_owned(),
        };
        let appends = [(); 2].map(|()| {
            let (bus, bus_id) = (fixture.create_impl(), bus_id.clone());
            env.spawn(async move {
                bus.append(AppendRequest {
                    bus_id: Some(bus_id),
                    payload: Some(variant_name_to_payload("intention")),
                })
                .await
            })
        });
        let mut positions = Vec::new();
        for append in appends {
            positions.push(
                append
                    .await?
                    .expect("each append should recover")
                    .log_position,
            );
        }
        positions.sort();
        assert_eq!(
            positions,
            [0, 1],
            "the appends should take distinct positions"
        );

        let entries = fixture
            .create_impl()
            .poll(PollRequest {
                bus_id: Some(bus_id),
                start_log_position: 0,
                max_entries: 10,
                filter: None,
            })
            .await?
            .entries;
        let retries: Vec<_> = entries
            .iter()
            .map(|entry| {
                entry
                    .header
                    .as_ref()
                    .and_then(|header| header.nonce.as_ref())
                    .map(|nonce| nonce.retry_count)
            })
            .collect();
        assert_eq!(
            retries,
            [Some(1), Some(2)],
            "the first append lands on its rewrite; the second takes a third write"
        );
        Ok(())
    }

    // Every append is lost: no success, no commit.
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusSimpleMemory, agentbus_tests::Lost>, suffix = bus_simple_memory, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChanneledSvc, agentbus_tests::Lost>, suffix = bus_channeled_svc, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChained, agentbus_tests::Lost>, suffix = bus_chained, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2, agentbus_tests::Lost>, suffix = space_in_memory_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2Windowed, agentbus_tests::Lost>, suffix = space_in_memory_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2, agentbus_tests::Lost>, suffix = space_channeled_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2Windowed, agentbus_tests::Lost>, suffix = space_channeled_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2, agentbus_tests::Lost>, suffix = space_caching_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2Windowed, agentbus_tests::Lost>, suffix = space_caching_v2_windowed, sim_only)]
    pub async fn run_fi_lost<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_fault_test(
            fixture.create_impl(),
            fixture.get_env(),
            false,
            false,
            Some("Lost"),
        );
        Ok(())
    }

    // Every append commits but returns an error.
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusSimpleMemory, agentbus_tests::CommitThenError>, suffix = bus_simple_memory, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChanneledSvc, agentbus_tests::CommitThenError>, suffix = bus_channeled_svc, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChained, agentbus_tests::CommitThenError>, suffix = bus_chained, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2, agentbus_tests::CommitThenError>, suffix = space_in_memory_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2Windowed, agentbus_tests::CommitThenError>, suffix = space_in_memory_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2, agentbus_tests::CommitThenError>, suffix = space_channeled_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2Windowed, agentbus_tests::CommitThenError>, suffix = space_channeled_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2, agentbus_tests::CommitThenError>, suffix = space_caching_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2Windowed, agentbus_tests::CommitThenError>, suffix = space_caching_v2_windowed, sim_only)]
    pub async fn run_fi_commit_then_error<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_fault_test(
            fixture.create_impl(),
            fixture.get_env(),
            false,
            true,
            Some("CommitThenError"),
        );
        Ok(())
    }

    // Every append returns an error but later commits.
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusSimpleMemory, agentbus_tests::ErrorThenCommit>, suffix = bus_simple_memory, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChanneledSvc, agentbus_tests::ErrorThenCommit>, suffix = bus_channeled_svc, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChained, agentbus_tests::ErrorThenCommit>, suffix = bus_chained, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2, agentbus_tests::ErrorThenCommit>, suffix = space_in_memory_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2Windowed, agentbus_tests::ErrorThenCommit>, suffix = space_in_memory_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2, agentbus_tests::ErrorThenCommit>, suffix = space_channeled_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2Windowed, agentbus_tests::ErrorThenCommit>, suffix = space_channeled_v2_windowed, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2, agentbus_tests::ErrorThenCommit>, suffix = space_caching_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2Windowed, agentbus_tests::ErrorThenCommit>, suffix = space_caching_v2_windowed, sim_only)]
    pub async fn run_fi_error_then_commit<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_fault_test(
            fixture.create_impl(),
            fixture.get_env(),
            false,
            true,
            Some("ErrorThenCommit"),
        );
        Ok(())
    }

    // Mixed faults at the bus layer: all 16 orderings are legal.
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusSimpleMemory, agentbus_tests::Mixed>, suffix = bus_simple_memory, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChanneledSvc, agentbus_tests::Mixed>, suffix = bus_channeled_svc, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::BusChained, agentbus_tests::Mixed>, suffix = bus_chained, sim_only)]
    pub async fn run_fi_permutations_bus<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_permutations_with_faults_test(
            fixture.create_impl(),
            fixture.get_env(),
            &BUS_LEVEL_OUTCOMES,
            &[],
        );
        Ok(())
    }

    // Mixed faults at the space layer under V2: 9 orderings, plus 3 rare ones.
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2, agentbus_tests::Mixed>, suffix = space_in_memory_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2, agentbus_tests::Mixed>, suffix = space_channeled_v2, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2, agentbus_tests::Mixed>, suffix = space_caching_v2, sim_only)]
    pub async fn run_fi_permutations_space_v2<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_permutations_with_faults_test(
            fixture.create_impl(),
            fixture.get_env(),
            &V2_SPACE_LEVEL_OUTCOMES,
            &V2_RARE_SPACE_LEVEL_OUTCOMES,
        );
        Ok(())
    }

    // Mixed faults at the space layer under `WindowedSequencer`: 9 orderings, plus 4 rare ones.
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceInMemoryV2Windowed, agentbus_tests::Mixed>, suffix = space_in_memory, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceChanneledV2Windowed, agentbus_tests::Mixed>, suffix = space_channeled, sim_only)]
    #[scenario_for(agentbus_tests::FaultFixture<agentbus_tests::SpaceCachingV2Windowed, agentbus_tests::Mixed>, suffix = space_caching, sim_only)]
    pub async fn run_fi_permutations_space_windowed<F>(fixture: &F) -> Result<()>
    where
        F: AgentBusTestFixture + ConformanceFixture<Env = Simulator, Impl: Clone>,
    {
        run_permutations_with_faults_test(
            fixture.create_impl(),
            fixture.get_env(),
            &V2_SPACE_LEVEL_OUTCOMES,
            &WINDOWED_RARE_SPACE_LEVEL_OUTCOMES,
        );
        Ok(())
    }
}

pub use defs::*;

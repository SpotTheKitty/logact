/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Voters configured through the policy register, under `FIRST_BOOLEAN_WINS`
//! so their votes decide. The voters are stateless rule-based voters, so every
//! evaluation of an intention gives the same verdict.

#[conformance_macros::scenarios(commit_service_voters_list)]
mod defs {
    use std::collections::HashMap;

    use agent_bus_proto_rust::agent_bus::BusEntry;
    use agent_bus_proto_rust::agent_bus::DeciderPolicy;
    use agent_bus_proto_rust::agent_bus::Intention;
    use agent_bus_proto_rust::agent_bus::Payload;
    use agent_bus_proto_rust::agent_bus::VoterConfig;
    use agent_bus_proto_rust::agent_bus::base_engine_control;
    use agent_bus_proto_rust::agent_bus::control;
    use agent_bus_proto_rust::agent_bus::intention;
    use agent_bus_proto_rust::agent_bus::payload;
    use agentbus_api::AgentBus;
    use agentbus_api::AppendRequest;
    use agentbus_api::Environment;
    use agentbus_tests::common::helpers::append_vote;
    use agentbus_tests::common::helpers::read_linearizable_snapshot;
    use anyhow::Result;
    use logact_commit_service_api::CommitIntentionCommand;
    use logact_commit_service_api::CommitSvc;
    use rand::RngExt as _;

    use crate::fixtures::CheckpointFixture;
    use crate::fixtures::DeciderPolicyFixture;
    use crate::fixtures::SettableDeciderPolicy;
    use crate::fixtures::approving_voter;
    use crate::fixtures::denying_voter;

    const FORBIDDEN: &str = "forbidden";

    fn intention(bus_id: &str, body: &str) -> CommitIntentionCommand {
        CommitIntentionCommand {
            bus_id: agentbus_api::BusId {
                agent_bus_id: bus_id.to_string(),
            },
            intention: intention::Intention::StringIntention(body.to_string()),
        }
    }

    fn voters(entries: &[(&str, VoterConfig)]) -> HashMap<String, VoterConfig> {
        entries
            .iter()
            .map(|(id, config)| (id.to_string(), config.clone()))
            .collect()
    }

    /// Whether `fixture` runs voters whose votes decide.
    fn runs_deciding_voters<F: DeciderPolicyFixture>(fixture: &F) -> bool {
        fixture.supports_first_boolean_wins() && fixture.runs_voters()
    }

    /// `FIRST_BOOLEAN_WINS` with `voters`, on a fresh bus.
    async fn set_up<F: DeciderPolicyFixture>(
        fixture: &F,
        prefix: &str,
        voters: HashMap<String, VoterConfig>,
    ) -> Result<String> {
        fixture
            .set_decider_policy(DeciderPolicy::FirstBooleanWins)
            .await?;
        fixture.policy_controller().set_voters(voters).await?;
        Ok(format!(
            "{prefix}-{}",
            fixture.get_env().with_rng(|rng| rng.random::<u64>())
        ))
    }

    async fn read_log<F: DeciderPolicyFixture>(
        fixture: &F,
        service: &F::Impl,
        bus_id: &str,
    ) -> Vec<BusEntry> {
        read_linearizable_snapshot(
            service.agent_bus(),
            bus_id.to_string(),
            0,
            None,
            fixture.get_env().as_ref(),
            Some(64),
        )
        .await
        .0
    }

    fn payloads(entries: &[BusEntry]) -> impl Iterator<Item = (i64, &payload::Payload)> {
        entries.iter().filter_map(|entry| {
            Some((
                entry.header.as_ref()?.log_position,
                entry.payload.as_ref()?.payload.as_ref()?,
            ))
        })
    }

    /// The IDs of the voters that voted on `intention_id`, sorted.
    fn voter_ids(entries: &[BusEntry], intention_id: i64) -> Vec<String> {
        let mut ids: Vec<_> = payloads(entries)
            .filter_map(|(_, payload)| match payload {
                payload::Payload::Vote(vote) if vote.intention_id == intention_id => {
                    Some(vote.voter_id.clone())
                }
                _ => None,
            })
            .collect();
        ids.sort();
        ids
    }

    /// Whether the first logged decision for `intention_id` is a commit.
    fn first_decision(entries: &[BusEntry], intention_id: i64) -> Option<bool> {
        payloads(entries).find_map(|(_, payload)| match payload {
            payload::Payload::Commit(commit) if commit.intention_id == intention_id => Some(true),
            payload::Payload::Abort(abort) if abort.intention_id == intention_id => Some(false),
            _ => None,
        })
    }

    fn policy_batch_count(entries: &[BusEntry]) -> usize {
        payloads(entries)
            .filter(|(_, payload)| {
                matches!(
                    payload,
                    payload::Payload::Control(control) if matches!(
                        &control.control,
                        Some(control::Control::BaseEngineControl(engine_control)) if matches!(
                            engine_control.control,
                            Some(base_engine_control::Control::PolicyBatch(_))
                        )
                    )
                )
            })
            .count()
    }

    async fn append_intention(
        bus: &impl AgentBus,
        bus_id: &str,
        intention: Intention,
    ) -> Result<i64> {
        Ok(bus
            .append(AppendRequest {
                bus_id: Some(agentbus_api::BusId {
                    agent_bus_id: bus_id.to_string(),
                }),
                payload: Some(Payload {
                    payload: Some(payload::Payload::Intention(intention)),
                }),
            })
            .await?
            .log_position)
    }

    /// Commit `body`, check its outcome, and return its position.
    async fn commit_expecting<S: CommitSvc>(
        service: &S,
        bus_id: &str,
        body: &str,
        approved: bool,
    ) -> Result<i64> {
        let outcome = service.commit_intention(intention(bus_id, body)).await?;
        anyhow::ensure!(
            outcome.approved == approved,
            "{body:?}: expected approved={approved}, returned {outcome:?}"
        );
        Ok(outcome.log_position)
    }

    /// Voters added and removed through the policy register take effect on the
    /// next commit: each configured voter votes exactly once on each
    /// intention, removed voters stop voting, and voters with identical
    /// configs vote independently under their own IDs.
    #[scenario]
    pub async fn run_test_voters_follow_policy_changes<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        if !runs_deciding_voters(fixture) {
            return Ok(());
        }
        let bus_id = set_up(
            fixture,
            "voter-lifecycle",
            voters(&[("deny", denying_voter(FORBIDDEN))]),
        )
        .await?;
        let service = fixture.create_impl();
        let denied = commit_expecting(&service, &bus_id, "forbidden 1", false).await?;
        let approved = commit_expecting(&service, &bus_id, "allowed 1", true).await?;
        let entries = read_log(fixture, &service, &bus_id).await;
        anyhow::ensure!(voter_ids(&entries, denied) == ["deny"]);
        anyhow::ensure!(voter_ids(&entries, approved) == ["deny"]);

        fixture
            .policy_controller()
            .set_voters(voters(&[
                ("deny", denying_voter(FORBIDDEN)),
                ("allow-a", approving_voter()),
                ("allow-b", approving_voter()),
            ]))
            .await?;
        let three = commit_expecting(&service, &bus_id, "allowed 2", true).await?;
        let entries = read_log(fixture, &service, &bus_id).await;
        anyhow::ensure!(
            voter_ids(&entries, three) == ["allow-a", "allow-b", "deny"],
            "each of three voters, two with identical configs, must vote once; got {:?}",
            voter_ids(&entries, three)
        );

        fixture
            .policy_controller()
            .set_voters(voters(&[("allow-b", approving_voter())]))
            .await?;
        let removed = commit_expecting(&service, &bus_id, "forbidden 2", true).await?;
        let entries = read_log(fixture, &service, &bus_id).await;
        anyhow::ensure!(
            voter_ids(&entries, removed) == ["allow-b"],
            "removed voters must not vote; got {:?}",
            voter_ids(&entries, removed)
        );
        Ok(())
    }

    /// Commit through one server, then through a fresh one. Returns the log,
    /// the position the fresh server's denied intention landed at, and how
    /// many policy batches the log held before the fresh server started.
    async fn restart<F: DeciderPolicyFixture>(fixture: &F) -> Result<(Vec<BusEntry>, i64, usize)> {
        let bus_id = set_up(
            fixture,
            "voter-restart",
            voters(&[("deny", denying_voter(FORBIDDEN))]),
        )
        .await?;
        let first = fixture.create_impl();
        commit_expecting(&first, &bus_id, "forbidden 1", false).await?;
        let batches = policy_batch_count(&read_log(fixture, &first, &bus_id).await);

        let second = fixture.create_impl();
        let denied = commit_expecting(&second, &bus_id, "forbidden 2", false).await?;
        commit_expecting(&second, &bus_id, "allowed", true).await?;
        Ok((read_log(fixture, &second, &bus_id).await, denied, batches))
    }

    /// A new server reads the voters from the log, so they keep voting.
    #[scenario]
    pub async fn run_test_voters_survive_restart<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        if !runs_deciding_voters(fixture) {
            return Ok(());
        }
        let (entries, denied, _) = restart(fixture).await?;
        anyhow::ensure!(voter_ids(&entries, denied) == ["deny"]);
        Ok(())
    }

    /// A new server whose checkpoints outlived its predecessor does not append
    /// the policy again. One without them plans against an empty checkpoint,
    /// and its redundant batch is skipped on replay.
    #[scenario(sim_only)]
    pub async fn run_test_restart_with_durable_checkpoints_keeps_policy<F>(
        fixture: &F,
    ) -> Result<()>
    where
        F: DeciderPolicyFixture + CheckpointFixture,
    {
        if !runs_deciding_voters(fixture) || !fixture.is_checkpoint_durable() {
            return Ok(());
        }
        let (entries, _, batches) = restart(fixture).await?;
        anyhow::ensure!(
            policy_batch_count(&entries) == batches,
            "a restarted server with durable checkpoints must not append the policy again"
        );
        Ok(())
    }

    /// Under `FIRST_BOOLEAN_WINS`, a logged approving vote decides the
    /// intention even when a configured voter would deny it.
    #[scenario]
    pub async fn run_test_logged_vote_outranks_configured_voter<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        if !runs_deciding_voters(fixture) {
            return Ok(());
        }
        let bus_id = set_up(
            fixture,
            "logged-vote",
            voters(&[("deny", denying_voter(FORBIDDEN))]),
        )
        .await?;
        let service = fixture.create_impl();
        commit_expecting(&service, &bus_id, "allowed 1", true).await?;
        let earlier = append_intention(
            service.agent_bus(),
            &bus_id,
            Intention {
                intention: Some(intention::Intention::StringIntention(
                    "forbidden, but approved".to_string(),
                )),
                ..Default::default()
            },
        )
        .await?;
        append_vote(service.agent_bus(), bus_id.clone(), earlier, true).await;
        commit_expecting(&service, &bus_id, "allowed 2", true).await?;
        let entries = read_log(fixture, &service, &bus_id).await;
        anyhow::ensure!(
            first_decision(&entries, earlier) == Some(true),
            "the logged approving vote must commit the intention"
        );
        Ok(())
    }

    /// An intention whose policy-version constraint fails is aborted without
    /// asking the voters.
    #[scenario]
    pub async fn run_test_constraint_failure_skips_voters<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        if !runs_deciding_voters(fixture) {
            return Ok(());
        }
        let bus_id = set_up(
            fixture,
            "constraint-voters",
            voters(&[("allow", approving_voter())]),
        )
        .await?;
        let service = fixture.create_impl();
        commit_expecting(&service, &bus_id, "allowed 1", true).await?;
        let (_, version) = fixture.policy_controller().read_decider_policy().await?;
        let unmet = append_intention(
            service.agent_bus(),
            &bus_id,
            Intention {
                intention: Some(intention::Intention::StringIntention(
                    "future policy".to_string(),
                )),
                policy_version_constraint: Some(
                    intention::PolicyVersionConstraint::RequiredPolicyVersion(version + 1),
                ),
                ..Default::default()
            },
        )
        .await?;
        commit_expecting(&service, &bus_id, "allowed 2", true).await?;
        let entries = read_log(fixture, &service, &bus_id).await;
        anyhow::ensure!(
            first_decision(&entries, unmet) == Some(false),
            "an intention requiring policy {} at policy {version} must abort",
            version + 1
        );
        anyhow::ensure!(
            voter_ids(&entries, unmet).is_empty(),
            "voters must not vote on an intention whose constraint fails; got {:?}",
            voter_ids(&entries, unmet)
        );
        Ok(())
    }

    /// Reconfiguring an installed voter under the same ID is rejected before
    /// anything is appended.
    #[scenario]
    pub async fn run_test_reconfiguring_installed_voter_is_rejected<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        if !runs_deciding_voters(fixture) {
            return Ok(());
        }
        let bus_id = set_up(
            fixture,
            "voter-reconfigure",
            voters(&[("voter", denying_voter(FORBIDDEN))]),
        )
        .await?;
        let service = fixture.create_impl();
        commit_expecting(&service, &bus_id, "allowed", true).await?;
        let before = read_log(fixture, &service, &bus_id).await.len();

        fixture
            .policy_controller()
            .set_voters(voters(&[("voter", denying_voter("something else"))]))
            .await?;
        let result = service
            .commit_intention(intention(&bus_id, "after reconfiguring"))
            .await;
        anyhow::ensure!(
            result.is_err(),
            "reconfiguring an installed voter must be rejected; returned {result:?}"
        );
        anyhow::ensure!(
            read_log(fixture, &service, &bus_id).await.len() == before,
            "the rejection must happen before anything is appended"
        );
        Ok(())
    }
}

pub use defs::*;

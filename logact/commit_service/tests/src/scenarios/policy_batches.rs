/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Replay of `PolicyBatch` entries appended directly to the exposed bus, e.g. by
//! another commit-service instance sharing it.

#[conformance_macros::scenarios(commit_service_policy_batches_list)]
mod defs {
    use std::collections::HashMap;

    use agent_bus_proto_rust::agent_bus::AddVoterOp;
    use agent_bus_proto_rust::agent_bus::BaseEngineControl;
    use agent_bus_proto_rust::agent_bus::Control;
    use agent_bus_proto_rust::agent_bus::DeciderPolicy;
    use agent_bus_proto_rust::agent_bus::Payload;
    use agent_bus_proto_rust::agent_bus::PolicyBatch;
    use agent_bus_proto_rust::agent_bus::RemoveVoterOp;
    use agent_bus_proto_rust::agent_bus::VoterOp;
    use agent_bus_proto_rust::agent_bus::base_engine_control;
    use agent_bus_proto_rust::agent_bus::control;
    use agent_bus_proto_rust::agent_bus::intention;
    use agent_bus_proto_rust::agent_bus::payload;
    use agent_bus_proto_rust::agent_bus::voter_op;
    use agentbus_api::AgentBus;
    use agentbus_api::AppendRequest;
    use agentbus_api::Environment;
    use agentbus_tests::common::helpers::read_linearizable_snapshot;
    use anyhow::Context as _;
    use anyhow::Result;
    use logact_commit_service_api::CommitIntentionCommand;
    use logact_commit_service_api::CommitSvc;
    use rand::RngExt as _;

    use crate::fixtures::DeciderPolicyFixture;
    use crate::fixtures::SettableDeciderPolicy;
    use crate::fixtures::approving_voter;

    fn intention(bus_id: &str, body: &str) -> CommitIntentionCommand {
        CommitIntentionCommand {
            bus_id: agentbus_api::BusId {
                agent_bus_id: bus_id.to_string(),
            },
            intention: intention::Intention::StringIntention(body.to_string()),
        }
    }

    async fn append_payload(
        bus: &impl AgentBus,
        bus_id: &str,
        payload: payload::Payload,
    ) -> Result<i64> {
        Ok(bus
            .append(AppendRequest {
                bus_id: Some(agentbus_api::BusId {
                    agent_bus_id: bus_id.to_string(),
                }),
                payload: Some(Payload {
                    payload: Some(payload),
                }),
            })
            .await?
            .log_position)
    }

    async fn append_policy_batch(
        bus: &impl AgentBus,
        bus_id: &str,
        batch: PolicyBatch,
    ) -> Result<i64> {
        append_payload(
            bus,
            bus_id,
            payload::Payload::Control(Control {
                control: Some(control::Control::BaseEngineControl(BaseEngineControl {
                    control: Some(base_engine_control::Control::PolicyBatch(batch)),
                })),
            }),
        )
        .await
    }

    /// A fresh bus under `ON_BY_DEFAULT` with one approved commit, and the
    /// policy version applied to it.
    async fn approved_bus<F: DeciderPolicyFixture>(
        fixture: &F,
        service: &F::Impl,
        prefix: &str,
    ) -> Result<(String, i64)> {
        let version = fixture
            .policy_controller()
            .set_decider_policy(DeciderPolicy::OnByDefault)
            .await?;
        let bus_id = format!(
            "{prefix}-{}",
            fixture.get_env().with_rng(|rng| rng.random::<u64>())
        );
        let initial = service
            .commit_intention(intention(&bus_id, "initial"))
            .await?;
        anyhow::ensure!(initial.approved, "ON_BY_DEFAULT must approve");
        Ok((bus_id, version))
    }

    /// `PolicyBatch.decider_policy` is optional: an absent value leaves the
    /// decider unchanged, as when a batch only bumps the version or edits voters.
    #[scenario]
    pub async fn run_test_policy_batch_without_decider_policy_keeps_decider<
        F: DeciderPolicyFixture,
    >(
        fixture: &F,
    ) -> Result<()> {
        let controller = fixture.policy_controller();
        let version = controller
            .set_decider_policy(DeciderPolicy::OffByDefault)
            .await?;
        let service = fixture.create_impl();
        let bus_id = format!(
            "decider-less-batch-{}",
            fixture.get_env().with_rng(|rng| rng.random::<u64>())
        );
        let initial = service
            .commit_intention(intention(&bus_id, "initial"))
            .await?;
        anyhow::ensure!(!initial.approved, "OFF_BY_DEFAULT must deny");

        let next_version = controller
            .set_decider_policy(DeciderPolicy::OffByDefault)
            .await?;
        append_policy_batch(
            service.agent_bus(),
            &bus_id,
            PolicyBatch {
                expected_current_version: Some(version),
                new_version: next_version,
                ..Default::default()
            },
        )
        .await?;
        let outcome = service
            .commit_intention(intention(&bus_id, "after decider-less batch"))
            .await
            .context("a PolicyBatch without a decider policy must replay")?;
        anyhow::ensure!(
            !outcome.approved,
            "a PolicyBatch without a decider policy must keep OFF_BY_DEFAULT; returned {outcome:?}"
        );
        Ok(())
    }

    /// `PolicyBatch.new_version` must exceed `expected_current_version`; a batch
    /// that does not advance the version is skipped.
    #[scenario]
    pub async fn run_test_non_advancing_policy_batch_is_skipped<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        let controller = fixture.policy_controller();
        let version = controller
            .set_decider_policy(DeciderPolicy::OnByDefault)
            .await?;
        let service = fixture.create_impl();
        let bus_id = format!(
            "non-advancing-batch-{}",
            fixture.get_env().with_rng(|rng| rng.random::<u64>())
        );
        let initial = service
            .commit_intention(intention(&bus_id, "initial"))
            .await?;
        anyhow::ensure!(initial.approved, "ON_BY_DEFAULT must approve");

        append_policy_batch(
            service.agent_bus(),
            &bus_id,
            PolicyBatch {
                expected_current_version: Some(version),
                new_version: version,
                decider_policy: Some(DeciderPolicy::OffByDefault as i32),
                ..Default::default()
            },
        )
        .await?;
        let outcome = service
            .commit_intention(intention(&bus_id, "after non-advancing batch"))
            .await?;
        anyhow::ensure!(
            outcome.approved,
            "a PolicyBatch with new_version == expected_current_version ({version}) must be \
             skipped, keeping ON_BY_DEFAULT; returned {outcome:?}"
        );
        Ok(())
    }

    /// A batch applies only at its `expected_current_version`, and only if its
    /// `new_version` is greater; any other batch is skipped.
    #[scenario]
    pub async fn run_test_mismatched_policy_batches_are_skipped<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        let service = fixture.create_impl();
        let (bus_id, version) = approved_bus(fixture, &service, "mismatched-batch").await?;
        for (expected_current_version, new_version) in [
            (Some(version + 1), version + 2),
            (None, version + 1),
            (Some(version), version - 1),
        ] {
            append_policy_batch(
                service.agent_bus(),
                &bus_id,
                PolicyBatch {
                    expected_current_version,
                    new_version,
                    decider_policy: Some(DeciderPolicy::OffByDefault as i32),
                    ..Default::default()
                },
            )
            .await?;
            let outcome = service
                .commit_intention(intention(&bus_id, "after mismatched batch"))
                .await?;
            anyhow::ensure!(
                outcome.approved,
                "a PolicyBatch from {expected_current_version:?} to {new_version} at version \
                 {version} must be skipped, keeping ON_BY_DEFAULT; returned {outcome:?}"
            );
        }
        Ok(())
    }

    /// A malformed policy entry fails every later commit on its bus at the
    /// same entry, and nothing in its batch is applied.
    #[scenario]
    pub async fn run_test_malformed_policy_entry_blocks_commits<F: DeciderPolicyFixture>(
        fixture: &F,
    ) -> Result<()> {
        let add = |config| VoterOp {
            op: Some(voter_op::Op::Add(AddVoterOp { config })),
        };
        let batch = |decider_policy, voter_ops: Vec<(&str, VoterOp)>| PolicyBatch {
            decider_policy,
            voter_ops: voter_ops
                .into_iter()
                .map(|(id, op)| (id.to_string(), op))
                .collect::<HashMap<_, _>>(),
            ..Default::default()
        };
        let mut entries = vec![(
            "an unknown decider policy alongside a valid voter",
            batch(Some(99), vec![("valid", add(Some(approving_voter())))]),
        )];
        // Voter operations, and the standalone `DeciderPolicy` entry the engine
        // retired, mean nothing to a service that runs no voters.
        if fixture.runs_voters() {
            entries.extend([
                (
                    "a voter operation with no operation",
                    batch(
                        None,
                        vec![
                            ("valid", add(Some(approving_voter()))),
                            ("empty", VoterOp { op: None }),
                        ],
                    ),
                ),
                (
                    "a voter addition with no config",
                    batch(None, vec![("unconfigured", add(None))]),
                ),
                (
                    "the removal of an unknown voter",
                    batch(
                        None,
                        vec![(
                            "unknown",
                            VoterOp {
                                op: Some(voter_op::Op::Remove(RemoveVoterOp {})),
                            },
                        )],
                    ),
                ),
            ]);
        }
        let service = fixture.create_impl();
        for (description, batch) in entries {
            let (bus_id, version) = approved_bus(fixture, &service, "malformed-batch").await?;
            // A transport that can't encode the entry, such as Thrift with an
            // unknown enum value, rejects it before it reaches the log.
            let Ok(position) = append_policy_batch(
                service.agent_bus(),
                &bus_id,
                PolicyBatch {
                    expected_current_version: Some(version),
                    new_version: version + 1,
                    ..batch
                },
            )
            .await
            else {
                continue;
            };
            assert_blocked(fixture, &service, &bus_id, position, description).await?;
        }
        if fixture.runs_voters() {
            let (bus_id, _) = approved_bus(fixture, &service, "standalone-decider").await?;
            let position = append_payload(
                service.agent_bus(),
                &bus_id,
                payload::Payload::DeciderPolicy(DeciderPolicy::OffByDefault as i32),
            )
            .await?;
            assert_blocked(
                fixture,
                &service,
                &bus_id,
                position,
                "a standalone DeciderPolicy",
            )
            .await?;
        }
        Ok(())
    }

    async fn assert_blocked<F: DeciderPolicyFixture>(
        fixture: &F,
        service: &F::Impl,
        bus_id: &str,
        malformed: i64,
        description: &str,
    ) -> Result<()> {
        for attempt in ["first", "retried"] {
            let result = service
                .commit_intention(intention(bus_id, "after malformed entry"))
                .await;
            anyhow::ensure!(
                result.is_err(),
                "the {attempt} commit after {description} must fail; returned {result:?}"
            );
        }
        let (entries, _) = read_linearizable_snapshot(
            service.agent_bus(),
            bus_id.to_string(),
            malformed,
            None,
            fixture.get_env().as_ref(),
            Some(64),
        )
        .await;
        anyhow::ensure!(
            entries.iter().all(|entry| !matches!(
                entry.payload.as_ref().and_then(|p| p.payload.as_ref()),
                Some(payload::Payload::Vote(_) | payload::Payload::Commit(_))
            )),
            "nothing after {description} may be voted on or committed"
        );
        Ok(())
    }
}

pub use defs::*;

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use agent_bus_proto_rust::agent_bus::DeciderPolicy;
use agent_bus_proto_rust::agent_bus::VoterConfig;
pub use logact_commit_service_policy_proto_rust::logact_commit_service_engine_state::PerBusEngineState;
pub use logact_commit_service_policy_proto_rust::logact_commit_service_engine_state::VersionedDecider;

use crate::ApplyError;
use crate::StateMachineSpec;

/// Storage namespace for commit-service metadata: engine state, replay
/// checkpoints and the policy register. Persisted keys depend on it.
pub const ENGINE_STORAGE_PREFIX: &str = "engine/v1/";

/// Return the logical storage key for one bus's engine state.
///
/// Exposed for storage-level administrative tooling that must preserve the
/// serialized state bytes while conditionally advancing the stored position.
pub fn engine_state_key(bus_id: &str) -> String {
    format!("engine:state:{bus_id}")
}

/// Resolve the decider configuration and identity.
pub fn load_decider_spec_from_state(
    state: &PerBusEngineState,
) -> std::result::Result<StateMachineSpec<Option<i64>, DeciderPolicy>, ApplyError> {
    match &state.decider {
        Some(config) => {
            let policy = DeciderPolicy::try_from(config.policy).map_err(|_| {
                ApplyError::InvalidEngineState {
                    message: format!("unrecognized decider policy {}", config.policy),
                }
            })?;
            Ok(StateMachineSpec::new(Some(config.id), policy))
        }
        None => Ok(StateMachineSpec::new(None, DeciderPolicy::OnByDefault)),
    }
}

/// Installed voter configs in dispatch order.
pub fn state_voter_configs(state: &PerBusEngineState) -> Vec<(String, VoterConfig)> {
    let mut configs: Vec<_> = state
        .voters
        .iter()
        .map(|(voter_id, config)| (voter_id.clone(), config.clone()))
        .collect();
    // Voter ids may be caller-assigned strings (not just numeric log positions),
    // so order them lexicographically for a deterministic, total order.
    configs.sort_by(|(a, _), (b, _)| a.cmp(b));
    configs
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn unconfigured_bus_uses_default_policy() {
        let state = PerBusEngineState::default();

        let spec = load_decider_spec_from_state(&state)
            .expect("an unconfigured bus should use the default policy");
        assert_eq!(spec.config, DeciderPolicy::OnByDefault);
        assert_eq!(spec.id, None);
    }

    #[test]
    fn configured_bus_uses_its_policy_id() {
        let state = PerBusEngineState {
            decider: Some(VersionedDecider {
                policy: DeciderPolicy::FirstBooleanWins as i32,
                id: 17,
            }),
            ..Default::default()
        };

        let spec = load_decider_spec_from_state(&state)
            .expect("a recognized configured policy should load");
        assert_eq!(spec.config, DeciderPolicy::FirstBooleanWins);
        assert_eq!(spec.id, Some(17));
    }

    #[test]
    fn unrecognized_persisted_policy_is_an_error() {
        let state = PerBusEngineState {
            decider: Some(VersionedDecider { policy: 99, id: 17 }),
            ..Default::default()
        };

        let error = match load_decider_spec_from_state(&state) {
            Ok(_) => panic!("an unrecognized persisted policy should fail playback"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            ApplyError::InvalidEngineState { ref message }
                if message.contains("unrecognized decider policy 99")
        ));
    }

    /// The hand-written prost messages these generated types replaced.
    mod legacy {
        use std::collections::HashMap;

        use agent_bus_proto_rust::agent_bus::Payload;
        use agent_bus_proto_rust::agent_bus::VoterConfig;
        use prost_types::Any;

        #[derive(Clone, PartialEq, prost::Message)]
        pub struct PerBusEngineState {
            #[prost(message, repeated, tag = "1")]
            pub voter_configs: Vec<Any>,
            #[prost(map = "string, message", tag = "2")]
            pub voters: HashMap<String, VoterConfig>,
            #[prost(message, optional, tag = "3")]
            pub decider: Option<VersionedDecider>,
            #[prost(int64, optional, tag = "4")]
            pub applied_policy_version: Option<i64>,
        }

        #[derive(Clone, PartialEq, prost::Message)]
        pub struct VersionedDecider {
            #[prost(int32, tag = "1")]
            pub policy: i32,
            #[prost(int64, tag = "2")]
            pub id: i64,
        }

        #[derive(Clone, PartialEq, prost::Message)]
        pub struct DeciderState {
            #[prost(message, optional, tag = "2")]
            pub last_payload: Option<Payload>,
            #[prost(message, optional, tag = "3")]
            pub policy_state: Option<Any>,
        }

        #[derive(Clone, PartialEq, prost::Message)]
        pub struct FirstBooleanWinsState {
            #[prost(int64, optional, tag = "1")]
            pub pending: Option<i64>,
        }
    }

    /// Assert `current` and `legacy` encode identically and decode each other.
    fn assert_same_encoding<
        C: Message + Default + PartialEq + std::fmt::Debug,
        L: Message + Default,
    >(
        current: &C,
        legacy: &L,
    ) {
        assert_eq!(current.encode_to_vec(), legacy.encode_to_vec());
        assert_eq!(
            &C::decode(legacy.encode_to_vec().as_slice()).unwrap(),
            current
        );
        assert_eq!(
            L::decode(current.encode_to_vec().as_slice())
                .unwrap()
                .encode_to_vec(),
            legacy.encode_to_vec()
        );
    }

    #[test]
    fn generated_messages_keep_the_hand_written_encoding() {
        use agent_bus_proto_rust::agent_bus::Commit;
        use agent_bus_proto_rust::agent_bus::Payload;
        use agent_bus_proto_rust::agent_bus::VoterConfig;
        use agent_bus_proto_rust::agent_bus::payload;
        use logact_commit_service_policy_proto_rust::logact_commit_service_engine_state as generated;
        use prost_types::Any;

        let any = Any {
            type_url: "example/type".to_owned(),
            value: vec![1, 2, 3],
        };
        let voter = VoterConfig::default();
        let payload = Payload {
            payload: Some(payload::Payload::Commit(Commit {
                intention_id: 7,
                ..Default::default()
            })),
        };
        for (decider, version) in [(None, None), (Some((2, 9)), Some(4))] {
            assert_same_encoding(
                &PerBusEngineState {
                    voter_configs: vec![any.clone()],
                    voters: [("voter".to_owned(), voter.clone())].into(),
                    decider: decider.map(|(policy, id)| VersionedDecider { policy, id }),
                    applied_policy_version: version,
                    replay_decider_state: None,
                },
                &legacy::PerBusEngineState {
                    voter_configs: vec![any.clone()],
                    voters: [("voter".to_owned(), voter.clone())].into(),
                    decider: decider.map(|(policy, id)| legacy::VersionedDecider { policy, id }),
                    applied_policy_version: version,
                },
            );
        }
        assert_same_encoding(
            &generated::DeciderState {
                last_payload: Some(payload.clone()),
                policy_state: Some(any.clone()),
            },
            &legacy::DeciderState {
                last_payload: Some(payload),
                policy_state: Some(any),
            },
        );
        for pending in [None, Some(0), Some(5)] {
            assert_same_encoding(
                &generated::FirstBooleanWinsState { pending },
                &legacy::FirstBooleanWinsState { pending },
            );
        }
    }
}

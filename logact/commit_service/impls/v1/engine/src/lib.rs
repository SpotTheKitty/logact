/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The V1 `BaseEngine` and its storage-backed decider applicators, over the
//! shared building blocks in `logact_commit_service_common_engine`.

pub mod base_engine;
pub mod decider_state;
mod engine_state_storage;
#[cfg(test)]
mod faulty_storage;
mod observed_decider_factory;
pub mod policy_decider_applicator;
mod storage_concurrency_retry;
mod storage_write_result;

pub use base_engine::ApplicatorBinding;
pub use base_engine::BaseEngine;
pub use base_engine::BaseEngineConfig;
pub use base_engine::DeciderFactory;
pub use base_engine::DeciderFactoryImpl;
pub use base_engine::EngineContext;
pub use base_engine::EngineError;
pub use base_engine::EngineResult;
pub use decider_state::DeciderState;
pub use engine_state_storage::EngineStateLoadError;
pub use engine_state_storage::load_engine_state;
pub use engine_state_storage::save_engine_state;
pub use logact_commit_service_common_engine::*;
pub use observed_decider_factory::ObservedDeciderFactory;
pub use policy_decider_applicator::FirstBooleanWinsApplicator;
pub use policy_decider_applicator::OffByDefaultApplicator;
pub use policy_decider_applicator::OnByDefaultApplicator;
pub use storage_write_result::StorageWriteResultExt;

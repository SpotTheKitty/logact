/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! OSS integration tests (eg. DynamoDB integration tests)

mod conditional_write_space;

use agentbus_tests::agentbus_emit_integration;
use agentbus_tests::agentbus_scenarios;
use agentbus_tests::conditional_write_space_emit_integration;
use agentbus_tests::conditional_write_space_scenarios;
use agentbus_tests::fixtures::IntegrationFixture;
use agentbus_tests::fixtures::WriteOnceAgentBusV2GenericFixture;
use agentbus_tests::write_cache::fixtures::IntegrationMemoryCacheFixture;
use agentbus_tests::write_once_space::fixtures::FencedWriteOnceSpaceFixture;
use agentbus_tests::write_once_space::fixtures::WriteOnceAdapterFixture;
use agentbus_tests::write_once_space_emit_integration;
use agentbus_tests::write_once_space_scenarios;
use agentbus_writeonce::WindowedSequencer;
use conditional_write_space::fixtures::DynamoConditionalWriteSpaceFixture;

#[rustfmt::skip]
mod tests {
use super::*;

// =============================================================================
// AgentBus tests
// =============================================================================

agentbus_scenarios!(agentbus_emit_integration, dynamo, WriteOnceAgentBusV2GenericFixture<WriteOnceAdapterFixture<DynamoConditionalWriteSpaceFixture>, WindowedSequencer>);
agentbus_scenarios!(agentbus_emit_integration, bus_fenced_dynamo, WriteOnceAgentBusV2GenericFixture<FencedWriteOnceSpaceFixture<IntegrationMemoryCacheFixture<DynamoConditionalWriteSpaceFixture>>, WindowedSequencer>);

// =============================================================================
// WriteOnceSpace tests
// =============================================================================

write_once_space_scenarios!(write_once_space_emit_integration, dynamo, WriteOnceAdapterFixture<DynamoConditionalWriteSpaceFixture>);
write_once_space_scenarios!(write_once_space_emit_integration, wos_fenced_dynamo, FencedWriteOnceSpaceFixture<IntegrationMemoryCacheFixture<DynamoConditionalWriteSpaceFixture>>);

// =============================================================================
// ConditionalWriteSpace tests
// =============================================================================

conditional_write_space_scenarios!(conditional_write_space_emit_integration, cws_dynamo, DynamoConditionalWriteSpaceFixture);
}

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::rc::Rc;

use agent_bus_proto_rust::agent_bus::DeciderPolicy;
use agentbus_api::Environment;
use agentbus_api::logger::AgentbusLogger;

use crate::Applicator;
use crate::DeciderFactory;
use crate::DeciderFactoryImpl;
use crate::InMemoryStorage;
use crate::Observability;
use crate::ObservableApplicator;
use crate::StateMachineSpec;
use crate::Storage;

/// A [`DeciderFactory`] that wraps the default decider in an
/// [`ObservableApplicator`] (kind `"decider"`).
pub struct ObservedDeciderFactory<L, E, S = InMemoryStorage> {
    inner: DeciderFactoryImpl<S>,
    observability: Observability<L, E>,
}

impl<L, E, S> ObservedDeciderFactory<L, E, S> {
    pub fn new(storage: Rc<S>, observability: Observability<L, E>) -> Self {
        Self {
            inner: DeciderFactoryImpl::new(storage),
            observability,
        }
    }
}

impl<L, E, S> Clone for ObservedDeciderFactory<L, E, S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            observability: self.observability.clone(),
        }
    }
}

impl<S, L, E> DeciderFactory for ObservedDeciderFactory<L, E, S>
where
    S: Storage + 'static,
    L: AgentbusLogger + 'static,
    E: Environment + 'static,
{
    fn create_decider(
        &self,
        spec: StateMachineSpec<Option<i64>, DeciderPolicy>,
    ) -> Rc<dyn Applicator> {
        let decider = self.inner.create_decider(spec);
        Rc::new(ObservableApplicator::new(
            decider,
            "decider",
            self.observability.clone(),
        ))
    }
}

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! ObservableWriteCache: metrics instrumentation for WriteCache backends.

use std::rc::Rc;

use agentbus_api::AgentBusMetrics;
use agentbus_api::AgentbusLogger;
use agentbus_api::Environment;
use agentbus_api::FencedSpaceId;
use agentbus_api::LogRow;
use agentbus_api::ObservedCall;
use agentbus_api::WriteCache;
use agentbus_api::WriteCacheError;
use agentbus_api::WriteCacheId;
use agentbus_api::WriteCacheResult;
use agentbus_api::observed_call;
use bytes::Bytes;

const COMPONENT: &str = "write_cache";

/// Decorates a [`WriteCache`] with low-cardinality operation metrics and one
/// row per call. `num_errors` counts every failure. `Sealed`, `NotFound` and
/// `AlreadyFenced` also get their own counters, since takeovers cause them in
/// normal operation; `NotFound` can also mean the cache lost the instance.
pub struct ObservableWriteCache<W, E> {
    inner: W,
    metrics: Rc<dyn AgentBusMetrics>,
    logger: Rc<dyn AgentbusLogger>,
    environment: Rc<E>,
}

impl<W: Clone, E> Clone for ObservableWriteCache<W, E> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            metrics: self.metrics.clone(),
            logger: self.logger.clone(),
            environment: self.environment.clone(),
        }
    }
}

impl<W, E> ObservableWriteCache<W, E> {
    /// Wraps `inner`, recording each call in `metrics` and `logger`.
    pub fn new(
        inner: W,
        metrics: Rc<dyn AgentBusMetrics>,
        logger: Rc<dyn AgentbusLogger>,
        environment: Rc<E>,
    ) -> Self {
        Self {
            inner,
            metrics,
            logger,
            environment,
        }
    }

    fn record_outcome<T>(
        &self,
        call: &ObservedCall<'_>,
        row: LogRow,
        result: &WriteCacheResult<T>,
    ) {
        let row = row.add_string_field("component", COMPONENT);
        let row = match result {
            Ok(_) => row.add_i64_field("success", 1),
            Err(error) => {
                if let Some(counter) = write_cache_error_counter(error) {
                    call.record_counter(counter, 1);
                }
                row.add_i64_field("success", 0)
                    .error_code(write_cache_error_code(error))
                    .error_message(write_cache_error_message(error))
            }
        };
        self.logger.log_row(row);
    }
}

fn write_cache_error_counter(error: &WriteCacheError) -> Option<&'static str> {
    match error {
        WriteCacheError::Sealed => Some("num_sealed"),
        WriteCacheError::NotFound => Some("num_not_found"),
        WriteCacheError::AlreadyFenced(_) => Some("num_already_fenced"),
        WriteCacheError::Timeout(_)
        | WriteCacheError::Unavailable(_)
        | WriteCacheError::Internal(_) => None,
    }
}

fn write_cache_error_code(error: &WriteCacheError) -> &'static str {
    match error {
        WriteCacheError::Timeout(_) => "Timeout",
        WriteCacheError::Unavailable(_) => "Unavailable",
        WriteCacheError::Internal(_) => "Internal",
        WriteCacheError::Sealed => "Sealed",
        WriteCacheError::AlreadyFenced(_) => "AlreadyFenced",
        WriteCacheError::NotFound => "NotFound",
    }
}

/// Replaces `Observed::row`'s message, because `WriteCacheError`'s `Display`
/// leaves out the source even with `{:#}`.
fn write_cache_error_message(error: &WriteCacheError) -> String {
    match error {
        WriteCacheError::Sealed | WriteCacheError::NotFound => error.to_string(),
        WriteCacheError::Timeout(source)
        | WriteCacheError::Unavailable(source)
        | WriteCacheError::Internal(source)
        | WriteCacheError::AlreadyFenced(source) => format!("{error}: {source:#}"),
    }
}

impl<W: WriteCache, E: Environment> WriteCache for ObservableWriteCache<W, E> {
    async fn create(&self) -> WriteCacheResult<WriteCacheId> {
        let call = observed_call!(&*self.metrics);
        let observed = call.observe(&*self.environment, self.inner.create()).await;
        let mut row = observed.row("create");
        if let Ok(id) = &observed.result {
            row = row.add_string_field("resource_id", id.0.clone());
        }
        self.record_outcome(&call, row, &observed.result);
        observed.result
    }

    async fn write(
        &mut self,
        id: &WriteCacheId,
        target: &FencedSpaceId,
        address: u64,
        value: Bytes,
    ) -> WriteCacheResult<()> {
        let value_bytes = value.len() as i64;
        let call = observed_call!(&*self.metrics);
        call.record_histogram("value_bytes", value_bytes);
        let observed = call
            .observe(
                &*self.environment,
                self.inner.write(id, target, address, value),
            )
            .await;
        let row = observed
            .row("write")
            .add_string_field("resource_id", id.0.clone())
            .add_string_field("space_id", target.space_id.clone())
            .add_i64_field("position", address as i64)
            .add_i64_field("value_bytes", value_bytes);
        self.record_outcome(&call, row, &observed.result);
        observed.result
    }

    async fn flush(&self, id: &WriteCacheId, seal: bool) -> WriteCacheResult<()> {
        let call = observed_call!(&*self.metrics);
        let observed = call
            .observe(&*self.environment, self.inner.flush(id, seal))
            .await;
        let row = observed
            .row("flush")
            .add_string_field("resource_id", id.0.clone())
            .add_i64_field("seal", i64::from(seal));
        self.record_outcome(&call, row, &observed.result);
        observed.result
    }

    async fn delete(&self, id: &WriteCacheId) -> WriteCacheResult<()> {
        let call = observed_call!(&*self.metrics);
        let observed = call
            .observe(&*self.environment, self.inner.delete(id))
            .await;
        let row = observed
            .row("delete")
            .add_string_field("resource_id", id.0.clone());
        self.record_outcome(&call, row, &observed.result);
        observed.result
    }
}

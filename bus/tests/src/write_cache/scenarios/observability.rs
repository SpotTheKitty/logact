/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#[conformance_macros::scenarios(write_cache_observability_list)]
mod defs {
    use std::rc::Rc;

    use agentbus_api::FencedConditionalWriteSpace;
    use agentbus_api::FencedSpaceId;
    use agentbus_api::InMemoryLogger;
    use agentbus_api::InMemoryMetrics;
    use agentbus_api::LogRow;
    use agentbus_api::WriteCache;
    use agentbus_api::WriteCacheError;
    use agentbus_simulator::Simulator;
    use agentbus_write_cache::ObservableWriteCache;
    use anyhow::Context;
    use anyhow::Result;
    use bytes::Bytes;
    use conformance::ConformanceFixture;

    use crate::write_cache::fixtures::WriteCacheTestFixture;

    /// The fixture's cache in an [`ObservableWriteCache`] that records into
    /// the returned metrics and logger.
    fn observed<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> (
        ObservableWriteCache<F::Impl, F::Env>,
        Rc<InMemoryMetrics>,
        Rc<InMemoryLogger>,
    ) {
        let metrics = Rc::new(InMemoryMetrics::new());
        let logger = Rc::new(InMemoryLogger::new());
        let cache = ObservableWriteCache::new(
            fixture.create_impl(),
            metrics.clone(),
            logger.clone(),
            fixture.get_env(),
        );
        (cache, metrics, logger)
    }

    async fn take_space<F: WriteCacheTestFixture>(
        fixture: &F,
        space_id: &str,
    ) -> Result<FencedSpaceId> {
        let mut backing = fixture.backing().create_impl();
        let current = backing
            .read_fence(space_id)
            .await?
            .map(|fence| fence.version);
        let fence = backing
            .write_fence(space_id, current, Bytes::from("writer"))
            .await?
            .context("fence write conflicted")?;
        Ok(FencedSpaceId {
            space_id: space_id.to_owned(),
            fence_version: fence.version,
        })
    }

    fn field(row: &LogRow, key: &str) -> Option<String> {
        row.additional_fields
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.to_string())
    }

    /// Each call adds to its operation's count and latency and logs one row
    /// with the call's ids and outcome.
    #[scenario]
    pub async fn run_observable_cache_records_each_call<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let (mut cache, metrics, logger) = observed(fixture);
        let target = take_space(fixture, "observed").await?;
        let id = cache.create().await?;
        cache.write(&id, &target, 7, Bytes::from("value")).await?;
        cache.flush(&id, true).await?;
        cache.delete(&id).await?;

        let operations = ["create", "write", "flush", "delete"];
        for operation in operations {
            let metric = |name: &str| format!("{operation}.write_cache.{name}");
            assert_eq!(metrics.counter(&metric("num_calls")), 1, "{operation}");
            assert_eq!(
                metrics.histogram(&metric("latency_us")).len(),
                1,
                "{operation}"
            );
            assert_eq!(metrics.counter(&metric("num_errors")), 0, "{operation}");
        }
        assert_eq!(metrics.histogram("write.write_cache.value_bytes"), vec![5]);
        let rows = logger.rows();
        let names: Vec<_> = rows.iter().map(|row| row.api_call_name.as_str()).collect();
        assert_eq!(names, operations);
        for row in &rows {
            assert_eq!(field(row, "component").as_deref(), Some("write_cache"));
            assert_eq!(field(row, "resource_id"), Some(id.0.clone()));
            assert_eq!(field(row, "success").as_deref(), Some("1"));
        }
        assert_eq!(field(&rows[1], "space_id").as_deref(), Some("observed"));
        assert_eq!(field(&rows[1], "position").as_deref(), Some("7"));
        assert_eq!(field(&rows[1], "value_bytes").as_deref(), Some("5"));
        assert_eq!(field(&rows[2], "seal").as_deref(), Some("1"));
        Ok(())
    }

    /// Takeovers cause `Sealed`, `AlreadyFenced` and `NotFound` in normal
    /// operation, so each also gets its own counter.
    #[scenario]
    pub async fn run_observable_cache_counts_takeover_errors<F: WriteCacheTestFixture>(
        fixture: &F,
    ) -> Result<()> {
        let (mut cache, metrics, logger) = observed(fixture);
        let old = take_space(fixture, "taken over").await?;
        let (sealed, replaced) = (cache.create().await?, cache.create().await?);
        cache.flush(&sealed, true).await?;
        assert!(matches!(
            cache.write(&sealed, &old, 0, Bytes::new()).await,
            Err(WriteCacheError::Sealed)
        ));
        cache.write(&replaced, &old, 1, Bytes::new()).await?;
        take_space(fixture, "taken over").await?;
        assert!(matches!(
            cache.flush(&replaced, false).await,
            Err(WriteCacheError::AlreadyFenced(_))
        ));
        cache.delete(&sealed).await?;
        assert!(matches!(
            cache.flush(&sealed, false).await,
            Err(WriteCacheError::NotFound)
        ));

        for (metric, count) in [
            ("write.write_cache.num_errors", 1),
            ("write.write_cache.num_sealed", 1),
            ("flush.write_cache.num_errors", 2),
            ("flush.write_cache.num_already_fenced", 1),
            ("flush.write_cache.num_not_found", 1),
        ] {
            assert_eq!(metrics.counter(metric), count, "{metric}");
        }
        let rows = logger.rows();
        let codes: Vec<_> = rows.iter().map(|row| row.error_code.as_deref()).collect();
        assert_eq!(
            codes,
            [
                None,
                None,
                None,
                Some("Sealed"),
                None,
                Some("AlreadyFenced"),
                None,
                Some("NotFound"),
            ]
        );
        assert!(
            rows[5]
                .error_message
                .as_deref()
                .is_some_and(|message| message.starts_with("write cache fence already replaced: ")),
            "the message should include the error's source"
        );
        Ok(())
    }

    /// A lost backing request fails the flush with a real error, which counts
    /// in `num_errors` but not as a takeover.
    #[scenario(sim_only, latency_ms = 1, loss = 1.0)]
    pub async fn run_observable_cache_separates_real_errors<F>(fixture: &F) -> Result<()>
    where
        F: WriteCacheTestFixture + ConformanceFixture<Env = Simulator>,
    {
        let env = fixture.get_env();
        env.latency_injector().disable();
        let target = take_space(fixture, "lost").await?;
        let (mut cache, metrics, logger) = observed(fixture);
        let id = cache.create().await?;
        cache.write(&id, &target, 0, Bytes::from("value")).await?;
        env.latency_injector().enable();
        let flushed = cache.flush(&id, false).await;
        env.latency_injector().disable();

        let error = flushed.expect_err("a lost backing request should fail the flush");
        let code = logger.rows()[2].error_code.clone();
        assert!(
            matches!(
                (&error, code.as_deref()),
                (WriteCacheError::Timeout(_), Some("Timeout"))
                    | (WriteCacheError::Unavailable(_), Some("Unavailable"))
            ),
            "{error:?} was logged as {code:?}"
        );
        assert_eq!(metrics.counter("flush.write_cache.num_errors"), 1);
        for takeover in ["num_sealed", "num_not_found", "num_already_fenced"] {
            let metric = format!("flush.write_cache.{takeover}");
            assert_eq!(metrics.counter(&metric), 0, "{metric}");
        }
        assert_eq!(field(&logger.rows()[2], "success").as_deref(), Some("0"));
        Ok(())
    }
}
pub use defs::*;

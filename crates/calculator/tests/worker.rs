//! End-to-end test of the worker loop's failure handling against a real database.
//!
//! The queue's claim → dispatch → record loop is the only place a handler's
//! [`JobError`] becomes row state, so a mocked store would not prove the job
//! actually stops being claimable.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use nodus_calculator::{Config, Handler, JobError, Registry, Worker};
use nodus_store::jobs;
use nodus_store::models::{Job, job_status};
use sqlx::PgPool;
use tokio::time::Instant;

#[derive(Debug)]
struct AlwaysPermanent;

impl Handler for AlwaysPermanent {
    fn kind(&self) -> &'static str {
        "sync_user"
    }

    fn run<'a>(
        &'a self,
        _job: &'a Job,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobError>> + Send + 'a>> {
        Box::pin(std::future::ready(Err(JobError::permanent(
            "this instance does not serve favourites",
        ))))
    }
}

fn config() -> Config {
    Config {
        database_url: "postgres://unused".to_owned(),
        worker_id: "test:1".to_owned(),
        pool_size: 1,
        batch_size: 1,
        poll_interval: Duration::from_millis(1),
        lease: Duration::from_secs(600),
        replicas: 1,
        redis_url: None,
        kinds: None,
        max_rps_per_host: 1.0,
        budget_fraction: 0.5,
        event_retention_days: 90,
        post_retention_days: 14,
    }
}

/// Resolves once the job row reaches `failed`, so the worker loop can drain.
async fn wait_for_failed(pool: &PgPool, job_id: i64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status: String = sqlx::query_scalar("SELECT status FROM job WHERE id = $1")
            .bind(job_id)
            .fetch_one(pool)
            .await
            .expect("job row");
        if status == job_status::FAILED {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "permanent failure left the job in `{status}`"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_permanent_failure_on_the_first_attempt_is_terminal(pool: PgPool) {
    let mut registry = Registry::new();
    registry.register(std::sync::Arc::new(AlwaysPermanent));

    let job_id = jobs::enqueue(&pool, &jobs::NewJob::pending("sync_user", 0, "none", None))
        .await
        .expect("enqueue")
        .expect("no outstanding duplicate");

    let worker = Worker::new(pool.clone(), registry, config());
    tokio::time::timeout(
        Duration::from_secs(10),
        worker.run(wait_for_failed(&pool, job_id)),
    )
    .await
    .expect("the worker stops after the permanent failure")
    .expect("worker run");

    let (status, attempts, finished_at, last_error): (
        String,
        i16,
        Option<time::OffsetDateTime>,
        Option<String>,
    ) = sqlx::query_as("SELECT status, attempts, finished_at, last_error FROM job WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("job row");
    assert_eq!(status, job_status::FAILED);
    assert_eq!(attempts, 1);
    assert!(
        finished_at.is_some(),
        "a permanent failure must carry a finish time"
    );
    assert_eq!(
        last_error.as_deref(),
        Some("this instance does not serve favourites")
    );

    let reclaimed = jobs::claim(&pool, "test-worker", 10)
        .await
        .expect("claim after failure");
    assert!(
        reclaimed.is_empty(),
        "a permanently failed job is never re-queued"
    );
}

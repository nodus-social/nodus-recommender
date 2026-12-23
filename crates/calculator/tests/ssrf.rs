//! Regression tests for untrusted federated `account.acct` origins and blocked hosts.
//!
//! A remote acct is attacker-controlled text from another instance. Neither crawler
//! may create an `instance` row for an internal/IP origin, contact it, or crawl an
//! instance whose `blocked_at` is set.

use std::sync::Arc;

use nodus_calculator::handlers::{
    Handler, JobError, RefreshAccount, RefreshConfig, RefreshProfile, SyncConfig,
};
use nodus_store::crypto::TokenSealer;
use nodus_store::models::{Job, NewAccount};
use nodus_store::{accounts, jobs, users};
use sqlx::PgPool;

const KEY_B64: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

fn sealer() -> Arc<TokenSealer> {
    Arc::new(TokenSealer::from_base64(KEY_B64).expect("valid test key"))
}

fn new_account(host: &str, remote_id: i64, acct: &str) -> NewAccount {
    NewAccount {
        instance_host: host.to_owned(),
        remote_id: remote_id.to_string(),
        acct: acct.to_owned(),
        display_name: None,
        followers_count: 0,
        following_count: 0,
        last_status_at: None,
        bot: false,
        locked: false,
        discoverable: None,
        indexable: None,
        noindex: None,
    }
}

async fn enqueue_and_claim(pool: &PgPool, kind: &str, subject_id: i64) -> Job {
    let job = jobs::NewJob::pending(kind, 1, "account", Some(subject_id.to_string()));
    jobs::enqueue(pool, &job).await.expect("enqueue");
    let mut claimed = jobs::claim(pool, "test-worker", 1).await.expect("claim");
    assert_eq!(claimed.len(), 1);
    claimed.pop().expect("claimed job")
}

async fn instance_count(pool: &PgPool, host: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM instance WHERE host = $1")
        .bind(host)
        .fetch_one(pool)
        .await
        .expect("count instances")
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_account_does_not_create_or_crawl_an_internal_acct_origin(pool: PgPool) {
    users::ensure_instance(&pool, "home.test")
        .await
        .expect("home instance");
    accounts::upsert_many(
        &pool,
        &[new_account("home.test", 1, "alice@169.254.169.254")],
    )
    .await
    .expect("seed account");
    let account_id = accounts::find_id(&pool, "home.test", "1")
        .await
        .expect("lookup")
        .expect("account exists");

    let handler = RefreshAccount::new(pool.clone(), RefreshConfig::new(sealer(), 100.0));
    let job = enqueue_and_claim(&pool, "refresh_account", account_id).await;
    let error = handler
        .run(&job)
        .await
        .expect_err("an internal origin is skipped and the home host has no token");
    assert!(matches!(error, JobError::Retry { .. }));
    assert_eq!(instance_count(&pool, "169.254.169.254").await, 0);
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_account_skips_a_blocked_origin_instance(pool: PgPool) {
    users::ensure_instance(&pool, "home.test")
        .await
        .expect("home instance");
    sqlx::query(
        "INSERT INTO instance (host, blocked_at, last_contact_at) \
         VALUES ('blocked.example', now(), TIMESTAMPTZ '2000-01-01 00:00:00+00')",
    )
    .execute(&pool)
    .await
    .expect("blocked origin row");
    accounts::upsert_many(
        &pool,
        &[new_account("home.test", 1, "alice@blocked.example")],
    )
    .await
    .expect("seed account");
    let account_id = accounts::find_id(&pool, "home.test", "1")
        .await
        .expect("lookup")
        .expect("account exists");

    let handler = RefreshAccount::new(pool.clone(), RefreshConfig::new(sealer(), 100.0));
    let job = enqueue_and_claim(&pool, "refresh_account", account_id).await;
    let error = handler
        .run(&job)
        .await
        .expect_err("the blocked origin is skipped and the home host has no token");
    assert!(matches!(error, JobError::Retry { .. }));
    let untouched: bool = sqlx::query_scalar(
        "SELECT last_contact_at = TIMESTAMPTZ '2000-01-01 00:00:00+00' \
         FROM instance WHERE host = 'blocked.example'",
    )
    .fetch_one(&pool)
    .await
    .expect("read blocked instance");
    assert!(untouched, "ensure_instance must not touch a blocked origin");
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_account_refuses_a_blocked_home_instance(pool: PgPool) {
    sqlx::query("INSERT INTO instance (host, blocked_at) VALUES ('home.test', now())")
        .execute(&pool)
        .await
        .expect("blocked home row");
    accounts::upsert_many(&pool, &[new_account("home.test", 1, "alice")])
        .await
        .expect("seed account");
    let account_id = accounts::find_id(&pool, "home.test", "1")
        .await
        .expect("lookup")
        .expect("account exists");

    let handler = RefreshAccount::new(pool.clone(), RefreshConfig::new(sealer(), 100.0));
    let job = enqueue_and_claim(&pool, "refresh_account", account_id).await;
    let error = handler
        .run(&job)
        .await
        .expect_err("a blocked home instance must not be crawled");
    assert!(matches!(error, JobError::Permanent(_)));
    assert!(error.message().contains("blocked"));
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_profile_rejects_an_internal_acct_origin(pool: PgPool) {
    users::ensure_instance(&pool, "home.test")
        .await
        .expect("home instance");
    accounts::upsert_many(
        &pool,
        &[new_account("home.test", 1, "alice@127.0.0.1:6379")],
    )
    .await
    .expect("seed account");
    let account_id = accounts::find_id(&pool, "home.test", "1")
        .await
        .expect("lookup")
        .expect("account exists");

    let handler = RefreshProfile::new(pool.clone(), SyncConfig::new(sealer(), 100.0));
    let job = enqueue_and_claim(&pool, "refresh_profile", account_id).await;
    let error = handler
        .run(&job)
        .await
        .expect_err("an internal acct origin is rejected");
    assert!(matches!(error, JobError::Permanent(_)));
    assert!(error.message().contains("127.0.0.1:6379"));
    assert_eq!(instance_count(&pool, "127.0.0.1:6379").await, 0);
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_profile_skips_a_blocked_origin_instance(pool: PgPool) {
    users::ensure_instance(&pool, "home.test")
        .await
        .expect("home instance");
    sqlx::query(
        "INSERT INTO instance (host, blocked_at, last_contact_at) \
         VALUES ('blocked.example', now(), TIMESTAMPTZ '2000-01-01 00:00:00+00')",
    )
    .execute(&pool)
    .await
    .expect("blocked origin row");
    accounts::upsert_many(
        &pool,
        &[new_account("home.test", 1, "alice@blocked.example")],
    )
    .await
    .expect("seed account");
    let account_id = accounts::find_id(&pool, "home.test", "1")
        .await
        .expect("lookup")
        .expect("account exists");

    let handler = RefreshProfile::new(pool.clone(), SyncConfig::new(sealer(), 100.0));
    let job = enqueue_and_claim(&pool, "refresh_profile", account_id).await;
    let error = handler
        .run(&job)
        .await
        .expect_err("a blocked origin must not be crawled");
    assert!(matches!(error, JobError::Permanent(_)));
    assert!(error.message().contains("blocked"));
    let untouched: bool = sqlx::query_scalar(
        "SELECT last_contact_at = TIMESTAMPTZ '2000-01-01 00:00:00+00' \
         FROM instance WHERE host = 'blocked.example'",
    )
    .fetch_one(&pool)
    .await
    .expect("read blocked instance");
    assert!(untouched, "the blocked origin must not be contacted");
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_profile_refuses_a_blocked_home_instance(pool: PgPool) {
    sqlx::query("INSERT INTO instance (host, blocked_at) VALUES ('home.test', now())")
        .execute(&pool)
        .await
        .expect("blocked home row");
    accounts::upsert_many(&pool, &[new_account("home.test", 1, "alice")])
        .await
        .expect("seed account");
    let account_id = accounts::find_id(&pool, "home.test", "1")
        .await
        .expect("lookup")
        .expect("account exists");

    let handler = RefreshProfile::new(pool.clone(), SyncConfig::new(sealer(), 100.0));
    let job = enqueue_and_claim(&pool, "refresh_profile", account_id).await;
    let error = handler
        .run(&job)
        .await
        .expect_err("a blocked home instance must not be crawled");
    assert!(matches!(error, JobError::Permanent(_)));
    assert!(error.message().contains("blocked"));
}

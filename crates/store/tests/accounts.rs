//! Integration tests for [`nodus_store::accounts`]: batch deduplication and ranking columns.
//!
//! `following_count` is what the reference coverage gate divides by and
//! `last_status_at` is what freshness reads, so both must survive the batch upsert
//! instead of staying at their column defaults.

use nodus_store::accounts;
use nodus_store::models::NewAccount;
use nodus_store::users;
use sqlx::PgPool;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

fn new_account(host: &str, remote_id: &str, acct: &str, followers_count: i32) -> NewAccount {
    NewAccount {
        instance_host: host.to_owned(),
        remote_id: remote_id.to_owned(),
        acct: acct.to_owned(),
        display_name: None,
        followers_count,
        following_count: 0,
        last_status_at: None,
        bot: false,
        locked: false,
        discoverable: None,
        indexable: None,
        noindex: None,
    }
}

fn account(host: &str, remote_id: &str, acct: &str) -> NewAccount {
    new_account(host, remote_id, acct, 10)
}

async fn stored(pool: &PgPool, remote_id: &str) -> (i32, Option<OffsetDateTime>) {
    sqlx::query_as(
        "SELECT following_count, last_status_at FROM account \
         WHERE instance_host = 'remote.test' AND remote_id = $1",
    )
    .bind(remote_id)
    .fetch_one(pool)
    .await
    .expect("account row")
}

#[sqlx::test(migrations = "./migrations")]
async fn upsert_many_deduplicates_duplicate_accounts_in_same_batch(pool: PgPool) {
    let host = "mastodon.example";
    users::ensure_instance(&pool, host).await.expect("instance");

    let written = accounts::upsert_many(
        &pool,
        &[
            new_account(host, "100", "alice", 1),
            new_account(host, "100", "alice", 5),
        ],
    )
    .await
    .expect("duplicate (instance_host, remote_id) in one batch must succeed");
    assert_eq!(written, 1);

    let id = accounts::find_id(&pool, host, "100")
        .await
        .expect("find account")
        .expect("account exists");
    let account = accounts::get(&pool, id)
        .await
        .expect("read account")
        .expect("account row");
    assert_eq!(account.followers_count, 5);
}

#[sqlx::test(migrations = "./migrations")]
async fn upsert_many_deduplicates_case_variant_hosts_in_same_batch(pool: PgPool) {
    users::ensure_instance(&pool, "mastodon.example")
        .await
        .expect("instance");

    // `instance_host` is `citext`, so Postgres treats the two spellings as one key.
    let written = accounts::upsert_many(
        &pool,
        &[
            new_account("Mastodon.Example", "100", "alice", 1),
            new_account("mastodon.example", "100", "alice", 7),
        ],
    )
    .await
    .expect("case variants of one host must not hit ON CONFLICT twice");
    assert_eq!(written, 1);

    let id = accounts::find_id(&pool, "mastodon.example", "100")
        .await
        .expect("find account")
        .expect("account exists");
    let account = accounts::get(&pool, id)
        .await
        .expect("read account")
        .expect("account row");
    assert_eq!(account.followers_count, 7);
}

#[sqlx::test(migrations = "./migrations")]
async fn upsert_many_writes_following_count_and_last_status_at(pool: PgPool) {
    users::ensure_instance(&pool, "remote.test").await.unwrap();
    let posted_at = OffsetDateTime::parse("2024-05-01T12:34:56Z", &Rfc3339).unwrap();

    accounts::upsert_many(
        &pool,
        &[NewAccount {
            following_count: 42,
            last_status_at: Some(posted_at),
            ..account("remote.test", "1", "alice")
        }],
    )
    .await
    .unwrap();

    let (following, last_status_at) = stored(&pool, "1").await;
    assert_eq!(following, 42);
    assert_eq!(last_status_at, Some(posted_at));
}

#[sqlx::test(migrations = "./migrations")]
async fn a_later_upsert_without_a_timestamp_keeps_the_known_one(pool: PgPool) {
    users::ensure_instance(&pool, "remote.test").await.unwrap();
    let posted_at = OffsetDateTime::parse("2024-05-01T12:34:56Z", &Rfc3339).unwrap();

    accounts::upsert_many(
        &pool,
        &[NewAccount {
            following_count: 42,
            last_status_at: Some(posted_at),
            ..account("remote.test", "1", "alice")
        }],
    )
    .await
    .unwrap();

    // Counts are replaced (a following count can fall), while an instance that omits
    // `last_status_at` is sending no observation rather than "never posted".
    accounts::upsert_many(
        &pool,
        &[NewAccount {
            following_count: 7,
            last_status_at: None,
            ..account("remote.test", "1", "alice")
        }],
    )
    .await
    .unwrap();

    let (following, last_status_at) = stored(&pool, "1").await;
    assert_eq!(following, 7);
    assert_eq!(last_status_at, Some(posted_at));
}

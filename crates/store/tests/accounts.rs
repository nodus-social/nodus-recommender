//! Integration tests for [`nodus_store::accounts`].

use nodus_store::accounts;
use nodus_store::models::NewAccount;
use nodus_store::users;
use sqlx::PgPool;

fn new_account(host: &str, remote_id: &str, acct: &str, followers_count: i32) -> NewAccount {
    NewAccount {
        instance_host: host.to_owned(),
        remote_id: remote_id.to_owned(),
        acct: acct.to_owned(),
        display_name: None,
        followers_count,
        bot: false,
        locked: false,
        discoverable: None,
        indexable: None,
        noindex: None,
    }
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

//! Integration tests for [`nodus_store::profiles`].

use nodus_store::models::NewAccount;
use nodus_store::{accounts, profiles, users};
use sqlx::PgPool;

fn new_account(host: &str, remote_id: i64, acct: &str) -> NewAccount {
    NewAccount {
        instance_host: host.to_owned(),
        remote_id: remote_id.to_string(),
        acct: acct.to_owned(),
        display_name: None,
        followers_count: 10,
        following_count: 0,
        last_status_at: None,
        bot: false,
        locked: false,
        discoverable: None,
        indexable: None,
        noindex: None,
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn needing_graph_decodes_citext_instance_host(pool: PgPool) {
    users::ensure_instance(&pool, "home.test").await.unwrap();
    users::ensure_instance(&pool, "remote.test").await.unwrap();
    users::upsert(&pool, "home.test", "1", "me").await.unwrap();

    accounts::upsert_many(
        &pool,
        &[
            new_account("home.test", 1, "me"),
            new_account("remote.test", 42, "alice@remote.test"),
        ],
    )
    .await
    .unwrap();

    let me = accounts::find_id(&pool, "home.test", "1")
        .await
        .unwrap()
        .expect("own account exists");
    let alice = accounts::find_id(&pool, "remote.test", "42")
        .await
        .unwrap()
        .expect("followed account exists");

    accounts::replace_follows(&pool, me, &[alice], "server_sync")
        .await
        .unwrap();

    let targets = profiles::needing_graph(&pool, 10)
        .await
        .expect("needing_graph must decode citext instance_host");
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].id, alice);
    assert_eq!(targets[0].instance_host, "remote.test");
    assert_eq!(targets[0].remote_id, "42");
}

#[sqlx::test(migrations = "./migrations")]
async fn replace_edges_drops_self_edges_and_duplicate_targets(pool: PgPool) {
    users::ensure_instance(&pool, "home.test").await.unwrap();
    users::ensure_instance(&pool, "remote.test").await.unwrap();
    users::upsert(&pool, "home.test", "1", "me").await.unwrap();

    accounts::upsert_many(
        &pool,
        &[
            new_account("home.test", 1, "me"),
            new_account("remote.test", 42, "alice@remote.test"),
            new_account("remote.test", 43, "bob@remote.test"),
        ],
    )
    .await
    .unwrap();

    let me = accounts::find_id(&pool, "home.test", "1")
        .await
        .unwrap()
        .expect("own account exists");
    let alice = accounts::find_id(&pool, "remote.test", "42")
        .await
        .unwrap()
        .expect("alice exists");
    let bob = accounts::find_id(&pool, "remote.test", "43")
        .await
        .unwrap()
        .expect("bob exists");

    let written = profiles::replace_edges(
        &pool,
        me,
        profiles::EdgeSource::PublicFollow,
        &[
            (profiles::EdgeKind::Follow, me),
            (profiles::EdgeKind::Follow, alice),
            (profiles::EdgeKind::Follow, alice),
            (profiles::EdgeKind::Follow, bob),
        ],
    )
    .await
    .expect("a self-edge and a repeated target must not abort the batch");
    assert_eq!(written, 2);

    let targets = profiles::targets(&pool, me, profiles::EdgeKind::Follow)
        .await
        .expect("read follow targets");
    let mut expected = vec![alice, bob];
    expected.sort_unstable();
    assert_eq!(targets, expected);

    // A snapshot that only carries a self-edge still replaces the old edges.
    let replaced = profiles::replace_edges(
        &pool,
        me,
        profiles::EdgeSource::PublicFollow,
        &[(profiles::EdgeKind::Follow, me)],
    )
    .await
    .expect("a self-edge-only batch must replace prior edges");
    assert_eq!(replaced, 0);
    let remaining = profiles::targets(&pool, me, profiles::EdgeKind::Follow)
        .await
        .expect("read follow targets");
    assert_eq!(remaining, Vec::<i64>::new());
}

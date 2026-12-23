//! Integration tests for the data-subject export (`export::export_user`).
//!
//! The export is five runtime queries decoded into rows, so its correctness lives in
//! the column types and joins rather than in any Rust logic. These run against a real
//! Postgres, and the ids are ULIDs — opaque text rather than numbers — because that is
//! the shape migration `0017` made every instance id take.

use nodus_store::models::NewAccount;
use nodus_store::{accounts, export, users};
use sqlx::PgPool;

const HOST: &str = "export.test";
/// The user's own account id on [`HOST`]: a ULID, like a nodus instance prints.
const ME_ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
/// The followed account's id on [`HOST`].
const BOBO_ID: &str = "01BX5ZZKBKACTAV9WEVGEMMVRZ";
/// Followers the followed account has, to check the `int4 -> bigint` widening survives.
const FOLLOWEE_FOLLOWERS: i32 = 640;

fn new_account(remote_id: &str, acct: &str, followers_count: i32) -> NewAccount {
    NewAccount {
        instance_host: HOST.to_owned(),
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

#[sqlx::test(migrations = "./migrations")]
async fn export_user_keeps_opaque_account_ids_as_text(pool: PgPool) {
    users::ensure_instance(&pool, HOST).await.expect("instance");
    accounts::upsert_many(
        &pool,
        &[
            new_account(ME_ID, "me", 0),
            new_account(BOBO_ID, "bob", FOLLOWEE_FOLLOWERS),
        ],
    )
    .await
    .expect("accounts");
    let user = users::upsert(&pool, HOST, ME_ID, "me").await.expect("user");
    let me = accounts::find_id(&pool, HOST, ME_ID)
        .await
        .expect("find me")
        .expect("me exists");
    let bob = accounts::find_id(&pool, HOST, BOBO_ID)
        .await
        .expect("find bob")
        .expect("bob exists");

    accounts::replace_follows(&pool, me, &[bob], "server_sync")
        .await
        .expect("follow edge");
    sqlx::query(
        "INSERT INTO engagement_edge (actor_id, target_id, kind, count) \
         VALUES ($1, $2, 'favourite', 3)",
    )
    .bind(me)
    .bind(bob)
    .execute(&pool)
    .await
    .expect("engagement edge");
    let item_id: i64 = sqlx::query_scalar(
        "INSERT INTO recommendation_item (user_id, account_id, kind, score, model_version) \
         VALUES ($1, $2, 'account', 0.5, 0) RETURNING id",
    )
    .bind(user.id)
    .bind(bob)
    .fetch_one(&pool)
    .await
    .expect("recommendation item");
    sqlx::query(
        "INSERT INTO interaction_event (user_id, item_id, kind, client_ts, idempotency_key) \
         VALUES ($1, $2, 'click', now(), $3)",
    )
    .bind(user.id)
    .bind(item_id)
    .bind(vec![1_u8; 32])
    .execute(&pool)
    .await
    .expect("interaction event");

    let exported = export::export_user(&pool, user.id)
        .await
        .expect("export")
        .expect("the user exists");

    assert_eq!(exported.user.remote_id, ME_ID);
    assert_eq!(exported.follows.len(), 1);
    assert_eq!(exported.follows[0].account_acct, "bob");
    assert_eq!(exported.follows[0].account_id, BOBO_ID);
    assert_eq!(exported.engagements.len(), 1);
    assert_eq!(exported.engagements[0].account_acct, "bob");
    assert_eq!(exported.engagements[0].count, 3);
    assert_eq!(exported.events.len(), 1);
    assert_eq!(exported.events[0].item_id, item_id);
    assert_eq!(exported.recommendations.len(), 1);
    assert_eq!(
        exported.recommendations[0].followers_count,
        i64::from(FOLLOWEE_FOLLOWERS)
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn export_user_is_none_for_an_unknown_user(pool: PgPool) {
    let missing = export::export_user(&pool, uuid::Uuid::nil())
        .await
        .expect("export");
    assert!(
        missing.is_none(),
        "an unknown user is a 404, not empty data"
    );
}

//! Integration tests for the synthetic graph seeder.
//!
//! The seeder writes the columns migration `0017` turned into opaque text and the
//! `int4` follower counter, so these run against a real Postgres: every failure this
//! covers was a runtime type mismatch that only the driver can see.

use super::{HOST, Shape, seed};
use sqlx::PgPool;

/// A graph small enough to read by eye: four users over six accounts in two clusters.
const SHAPE: Shape = Shape {
    users: 4,
    accounts: 6,
    clusters: 2,
    truth_per_mille: 200,
};

#[sqlx::test(migrations = "../../crates/store/migrations")]
async fn seed_writes_text_instance_ids_and_integer_counters(pool: PgPool) {
    seed(&pool, SHAPE, 0x5eed).await.expect("seed");

    let accounts: Vec<(String, i32)> = sqlx::query_as(
        "SELECT remote_id, followers_count FROM account WHERE instance_host = $1 ORDER BY id",
    )
    .bind(HOST)
    .fetch_all(&pool)
    .await
    .expect("accounts");
    assert_eq!(accounts.len(), SHAPE.accounts);
    assert_eq!(
        accounts[0].0, "1",
        "the ids are the ordinals, spelled as text"
    );
    // Ordinal zero is a hub, so the popularity baseline has something to rank.
    assert!(accounts[0].1 >= 20_000, "hub followers: {}", accounts[0].1);

    let users: Vec<String> = sqlx::query_scalar(
        "SELECT instance_account_id FROM app_user \
         WHERE instance_host = $1 ORDER BY instance_account_id",
    )
    .bind(HOST)
    .fetch_all(&pool)
    .await
    .expect("users");
    assert_eq!(users, vec!["1", "2", "3", "4"]);

    // The graph the harness scores is keyed on `account.id`, and every user has to
    // resolve to an account row through the (instance, id) join `split::load` runs.
    let edges: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM follow_edge AS f \
         JOIN account AS a ON a.id = f.follower_id \
         WHERE a.instance_host = $1",
    )
    .bind(HOST)
    .fetch_one(&pool)
    .await
    .expect("edges");
    assert!(edges > 0, "the planted graph must carry follow edges");

    let resolved: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM app_user AS u \
         JOIN account AS a \
           ON a.instance_host = u.instance_host AND a.remote_id = u.instance_account_id \
         WHERE u.instance_host = $1",
    )
    .bind(HOST)
    .fetch_one(&pool)
    .await
    .expect("join");
    assert_eq!(resolved, i64::try_from(SHAPE.users).unwrap_or(0));
}

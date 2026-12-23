//! Regression tests for the post candidate bounds in issue #20.
//!
//! The exploration rung must stay a bounded two-hop walk, and the trending rung
//! must not divide by zero when a federated post carries a timestamp in the future.

use nodus_store::accounts;
use nodus_store::feed::posts::{self, EXPLORATION_ACCOUNT_LIMIT, EXPLORATION_FANOUT_PER_SEED};
use nodus_store::users;
use sqlx::PgPool;
use std::collections::HashSet;
use time::Duration;
use uuid::Uuid;

const HOME: &str = "home.test";
const REMOTE: &str = "remote.test";

/// Inserts (or finds) an account row on `host` and returns its id.
async fn account_on(pool: &PgPool, host: &str, remote_id: i64, acct: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "INSERT INTO account (instance_host, remote_id, acct) VALUES ($1, $2, $3) \
         ON CONFLICT (instance_host, remote_id) DO UPDATE SET acct = EXCLUDED.acct RETURNING id",
    )
    .bind(host)
    .bind(remote_id)
    .bind(acct)
    .fetch_one(pool)
    .await
    .expect("upsert the account row")
}

/// Inserts (or finds) a remote account row and returns its id.
async fn account(pool: &PgPool, remote_id: i64, acct: &str) -> i64 {
    account_on(pool, REMOTE, remote_id, acct).await
}

/// One signed-in user with their local account row, plus both instances.
async fn seed_me(pool: &PgPool) -> (Uuid, i64) {
    users::ensure_instance(pool, HOME).await.expect("home");
    users::ensure_instance(pool, REMOTE).await.expect("remote");
    let user = users::upsert(pool, HOME, "1", "me").await.expect("user");
    let me = account_on(pool, HOME, 1, "me").await;
    (user.id, me)
}

/// Inserts one remote status `age` before `now()`; a negative age is in the future.
async fn post(pool: &PgPool, remote_id: i64, account_id: i64, age: Duration) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "INSERT INTO status (instance_host, remote_id, account_id, content, visibility, created_at) \
         VALUES ($1, $2, $3, 'post ' || $2, 'public', now() - ($4 * interval '1 second')) \
         RETURNING id",
    )
    .bind(REMOTE)
    .bind(remote_id)
    .bind(account_id)
    .bind(age.whole_seconds())
    .fetch_one(pool)
    .await
    .expect("insert the status")
}

#[sqlx::test(migrations = "./migrations")]
async fn exploration_stops_at_two_hops(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let alice = account(&pool, 10, "alice").await;
    let bob = account(&pool, 11, "bob").await;
    let carol = account(&pool, 12, "carol").await;
    let dave = account(&pool, 13, "dave").await;
    accounts::replace_follows(&pool, me, &[alice], "server_sync")
        .await
        .expect("me follows alice");
    accounts::replace_follows(&pool, alice, &[bob], "expansion")
        .await
        .expect("alice follows bob");
    accounts::replace_follows(&pool, bob, &[carol], "expansion")
        .await
        .expect("bob follows carol");
    accounts::replace_follows(&pool, carol, &[dave], "expansion")
        .await
        .expect("carol follows dave");

    let two_hop = post(&pool, 100, bob, Duration::hours(1)).await;
    let three_hop = post(&pool, 101, carol, Duration::hours(1)).await;
    let four_hop = post(&pool, 102, dave, Duration::hours(1)).await;

    let rows = posts::exploration_candidates(&pool, user_id, 10)
        .await
        .expect("read bounded exploration");
    let ids: Vec<i64> = rows.iter().map(|row| row.status_id).collect();
    assert_eq!(
        ids,
        vec![two_hop],
        "only two-hop accounts may be explored; three-hop {three_hop}, four-hop {four_hop}"
    );
    assert!((rows[0].affinity - 0.34).abs() < 1e-6);
}

#[sqlx::test(migrations = "./migrations")]
async fn exploration_caps_fanout_per_seed(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let bridge = account(&pool, 20, "bridge").await;
    accounts::replace_follows(&pool, me, &[bridge], "server_sync")
        .await
        .expect("me follows the bridge");

    let mut followees = Vec::new();
    for offset in 0..EXPLORATION_FANOUT_PER_SEED + 5 {
        let author = account(&pool, 200 + offset, &format!("author{offset}")).await;
        post(&pool, 300 + offset, author, Duration::hours(1)).await;
        followees.push(author);
    }
    accounts::replace_follows(&pool, bridge, &followees, "expansion")
        .await
        .expect("bridge follows more accounts than the fanout cap");

    let rows = posts::exploration_candidates(&pool, user_id, 100)
        .await
        .expect("read bounded exploration");
    let distinct_accounts: HashSet<i64> = rows.iter().map(|row| row.account_id).collect();
    let fanout = usize::try_from(EXPLORATION_FANOUT_PER_SEED).expect("fanout fits usize");
    assert_eq!(
        distinct_accounts.len(),
        fanout,
        "one seed may contribute at most {EXPLORATION_FANOUT_PER_SEED} second-hop accounts"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn exploration_caps_second_hop_accounts(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let seed_count = EXPLORATION_ACCOUNT_LIMIT / EXPLORATION_FANOUT_PER_SEED + 1;
    let mut seeds = Vec::new();
    for seed_offset in 0..seed_count {
        let seed = account(&pool, 100 + seed_offset, &format!("seed{seed_offset}")).await;
        let mut followees = Vec::new();
        for fanout_offset in 0..EXPLORATION_FANOUT_PER_SEED {
            let author_remote = 1_000 + seed_offset * EXPLORATION_FANOUT_PER_SEED + fanout_offset;
            let author = account(&pool, author_remote, &format!("author{author_remote}")).await;
            post(&pool, 2_000 + author_remote, author, Duration::hours(1)).await;
            followees.push(author);
        }
        accounts::replace_follows(&pool, seed, &followees, "expansion")
            .await
            .expect("seed follows its fanout");
        seeds.push(seed);
    }
    accounts::replace_follows(&pool, me, &seeds, "server_sync")
        .await
        .expect("me follows every seed");

    let rows = posts::exploration_candidates(&pool, user_id, 500)
        .await
        .expect("read bounded exploration");
    let distinct_accounts: HashSet<i64> = rows.iter().map(|row| row.account_id).collect();
    let account_limit = usize::try_from(EXPLORATION_ACCOUNT_LIMIT).expect("limit fits usize");
    assert_eq!(
        distinct_accounts.len(),
        account_limit,
        "the second hop keeps at most {EXPLORATION_ACCOUNT_LIMIT} distinct accounts"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn trending_clamps_future_skewed_timestamps(pool: PgPool) {
    let (user_id, _me) = seed_me(&pool).await;
    let alice = account(&pool, 30, "alice").await;
    let bob = account(&pool, 31, "bob").await;
    let fresh = post(&pool, 400, alice, Duration::hours(1)).await;
    // A negative age puts this timestamp two hours ahead of the database clock.
    let future_skewed = post(&pool, 401, bob, Duration::hours(-2)).await;
    for id in [fresh, future_skewed] {
        sqlx::query("UPDATE status SET favourites_count = 10, reblogs_count = 2 WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .expect("give the post engagement");
    }

    let rows = posts::trending_candidates(&pool, user_id, 10)
        .await
        .expect("future-skewed timestamps must not divide by zero");
    let ids: Vec<i64> = rows.iter().map(|row| row.status_id).collect();
    assert_eq!(
        ids,
        vec![future_skewed, fresh],
        "future timestamps clamp to zero elapsed hours and rank by engagement / 2.0"
    );
}

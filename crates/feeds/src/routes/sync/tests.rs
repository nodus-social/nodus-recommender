//! Tests for the consent surface: turning sync off destroys everything derived
//! from the token, and deleting an account destroys it too.

use super::*;
use crate::config::Config;
use crate::state::Identity;
use axum::http::{HeaderValue, header};
use nodus_store::models::NewAccount;
use nodus_store::{accounts, jobs, users};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

fn test_config() -> Config {
    Config {
        database_url: String::new(),
        listen_addr: "127.0.0.1:0".parse().expect("valid addr"),
        web_origins: Vec::new(),
        public_base_url: "http://127.0.0.1:3000".to_owned(),
        sync_enabled: true,
        max_connections: 1,
        replicas: 1,
        redis_url: None,
        verify_cache_seconds: 600,
        verify_cache_capacity: 64,
        og_cache_seconds: 600,
        connect_timeout: Duration::from_secs(5),
        token_enc_key: None,
    }
}

async fn seed_accounts(pool: &PgPool, host: &str, remote_id: i64, acct: &str) -> (i64, i64) {
    accounts::upsert_many(
        pool,
        &[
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
            },
            NewAccount {
                instance_host: host.to_owned(),
                remote_id: "500".to_owned(),
                acct: "candidate".to_owned(),
                display_name: None,
                followers_count: 10,
                following_count: 0,
                last_status_at: None,
                bot: false,
                locked: false,
                discoverable: None,
                indexable: None,
                noindex: None,
            },
        ],
    )
    .await
    .expect("seed own and candidate accounts");
    let own_account_id = accounts::find_id(pool, host, &remote_id.to_string())
        .await
        .expect("find own account")
        .expect("own account exists");
    let candidate_id = accounts::find_id(pool, host, "500")
        .await
        .expect("find candidate")
        .expect("candidate exists");
    (own_account_id, candidate_id)
}

async fn seed_graph_edges(pool: &PgPool, own_account_id: i64, candidate_id: i64) {
    sqlx::query(
        "INSERT INTO follow_edge (follower_id, followee_id, source) \
         VALUES ($1, $2, 'server_sync')",
    )
    .bind(own_account_id)
    .bind(candidate_id)
    .execute(pool)
    .await
    .expect("seed follow_edge");

    sqlx::query(
        "INSERT INTO engagement_edge (actor_id, target_id, kind, count) \
         VALUES ($1, $2, 'favourite', 2)",
    )
    .bind(own_account_id)
    .bind(candidate_id)
    .execute(pool)
    .await
    .expect("seed engagement_edge");

    sqlx::query(
        "INSERT INTO profile_edge (account_id, kind, target_account_id, source) \
         VALUES ($1, 'follow', $2, 'server_sync')",
    )
    .bind(own_account_id)
    .bind(candidate_id)
    .execute(pool)
    .await
    .expect("seed profile_edge");
}

async fn seed_derived_rows(
    pool: &PgPool,
    user_id: Uuid,
    peer_id: Uuid,
    host: &str,
    remote_id: i64,
    acct: &str,
) {
    let (own_account_id, candidate_id) = seed_accounts(pool, host, remote_id, acct).await;
    seed_graph_edges(pool, own_account_id, candidate_id).await;

    sqlx::query(
        "INSERT INTO account_affinity (user_id, account_id, affinity, support) \
         VALUES ($1, $2, 0.9, 1)",
    )
    .bind(user_id)
    .bind(candidate_id)
    .execute(pool)
    .await
    .expect("seed affinity");

    sqlx::query(
        "INSERT INTO user_similarity \
             (user_id, other_user_id, similarity, co_follow, co_fav, co_reply, reciprocity) \
         VALUES ($1, $2, 0.5, 0.5, 0.0, 0.0, 0.0), \
                ($2, $1, 0.5, 0.5, 0.0, 0.0, 0.0)",
    )
    .bind(user_id)
    .bind(peer_id)
    .execute(pool)
    .await
    .expect("seed user_similarity");

    sqlx::query(
        "INSERT INTO reference_similarity (user_id, account_id, similarity, co_follow, coverage) \
         VALUES ($1, $2, 0.6, 0.6, 0.9)",
    )
    .bind(user_id)
    .bind(candidate_id)
    .execute(pool)
    .await
    .expect("seed reference_similarity");

    let item_id: i64 = sqlx::query_scalar(
        "INSERT INTO recommendation_item \
             (user_id, account_id, kind, score, reason, model_version) \
         VALUES ($1, $2, 'account', 0.9, '{}'::jsonb, 0) RETURNING id",
    )
    .bind(user_id)
    .bind(candidate_id)
    .fetch_one(pool)
    .await
    .expect("seed item");

    sqlx::query(
        "INSERT INTO interaction_event \
             (user_id, item_id, kind, client_ts, idempotency_key) \
         VALUES ($1, $2, 'click', now(), $3)",
    )
    .bind(user_id)
    .bind(item_id)
    .bind(vec![1_u8; 32])
    .execute(pool)
    .await
    .expect("seed interaction_event");

    jobs::enqueue(pool, &jobs::NewJob::sync_user(&user_id))
        .await
        .expect("enqueue job");
}

async fn seed_user_with_derived_state(
    pool: &PgPool,
    host: &str,
    remote_id: i64,
    acct: &str,
    token: &str,
) -> (AppState, HeaderMap, Uuid, [u8; 32]) {
    users::ensure_instance(pool, host).await.expect("instance");
    let user = users::upsert(pool, host, &(remote_id).to_string(), acct)
        .await
        .expect("user");
    let peer = users::upsert(pool, host, &(remote_id + 1).to_string(), "peer")
        .await
        .expect("peer");
    users::set_sync_token(
        pool,
        user.id,
        b"sealed-token",
        &["read".to_owned()],
        &fingerprint(token),
    )
    .await
    .expect("set_sync_token");
    users::set_telemetry_opt_in(pool, user.id, true)
        .await
        .expect("opt in");

    seed_derived_rows(pool, user.id, peer.id, host, remote_id, acct).await;

    let state = AppState::new(
        pool.clone(),
        test_config(),
        Arc::new(nodus_cache::InMemoryCache::new()),
    );
    let key = verification_fingerprint(host, token);
    state
        .identities
        .insert(
            key,
            Identity {
                instance_host: host.to_owned(),
                instance_account_id: remote_id.to_string(),
                acct: acct.to_owned(),
            },
        )
        .await;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).expect("auth header"),
    );
    headers.insert(
        axum::http::HeaderName::from_static("x-instance-host"),
        HeaderValue::from_str(host).expect("host header"),
    );

    (state, headers, user.id, key)
}

async fn assert_user_derived_data_purged(
    pool: &PgPool,
    state: &AppState,
    user_id: Uuid,
    identity_key: &[u8; 32],
) {
    let affinity: i64 =
        sqlx::query_scalar("SELECT count(*) FROM account_affinity WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(pool)
            .await
            .expect("count affinity");
    assert_eq!(affinity, 0);

    let user_sim: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM user_similarity WHERE user_id = $1 OR other_user_id = $1",
    )
    .bind(user_id)
    .fetch_one(pool)
    .await
    .expect("count user_similarity");
    assert_eq!(user_sim, 0);

    let ref_sim: i64 =
        sqlx::query_scalar("SELECT count(*) FROM reference_similarity WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(pool)
            .await
            .expect("count reference_similarity");
    assert_eq!(ref_sim, 0);

    let events: i64 =
        sqlx::query_scalar("SELECT count(*) FROM interaction_event WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(pool)
            .await
            .expect("count interaction_event");
    assert_eq!(events, 0);

    let recommendations: i64 =
        sqlx::query_scalar("SELECT count(*) FROM recommendation_item WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(pool)
            .await
            .expect("count recommendation_item");
    assert_eq!(recommendations, 0);

    let user_account: i64 = sqlx::query_scalar(
        "SELECT account.id FROM app_user \
         JOIN account ON account.instance_host = app_user.instance_host \
             AND account.remote_id = app_user.instance_account_id \
         WHERE app_user.id = $1",
    )
    .bind(user_id)
    .fetch_one(pool)
    .await
    .expect("resolve user account");

    let follow_edges: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM follow_edge WHERE follower_id = $1 AND source = 'server_sync'",
    )
    .bind(user_account)
    .fetch_one(pool)
    .await
    .expect("count follow_edge");
    assert_eq!(follow_edges, 0);

    let engagement_edges: i64 =
        sqlx::query_scalar("SELECT count(*) FROM engagement_edge WHERE actor_id = $1")
            .bind(user_account)
            .fetch_one(pool)
            .await
            .expect("count engagement_edge");
    assert_eq!(engagement_edges, 0);

    let profile_edges: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM profile_edge WHERE account_id = $1 AND source = 'server_sync'",
    )
    .bind(user_account)
    .fetch_one(pool)
    .await
    .expect("count profile_edge");
    assert_eq!(profile_edges, 0);

    let pending_jobs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job \
         WHERE subject_kind = 'user' AND subject_id = $1 AND status = 'pending'",
    )
    .bind(user_id.to_string())
    .fetch_one(pool)
    .await
    .expect("count pending jobs");
    assert_eq!(pending_jobs, 0);

    let cancelled_jobs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job \
         WHERE subject_kind = 'user' AND subject_id = $1 AND status = 'cancelled'",
    )
    .bind(user_id.to_string())
    .fetch_one(pool)
    .await
    .expect("count cancelled jobs");
    assert_eq!(cancelled_jobs, 1);

    assert!(
        state.identities.get(identity_key).await.is_none(),
        "cached identity must be evicted"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn delete_me_purges_derived_tables_cancels_jobs_and_evicts_identity(pool: PgPool) {
    let (state, headers, user_id, key) =
        seed_user_with_derived_state(&pool, "home.example", 10, "me", "tok-delete-me").await;

    let Json(resp) = delete_me(State(state.clone()), headers)
        .await
        .expect("delete_me succeeds");
    assert!(!resp.sync_enabled);
    assert!(!resp.telemetry_opt_in);

    let deleted_at: Option<time::OffsetDateTime> =
        sqlx::query_scalar("SELECT deleted_at FROM app_user WHERE id = $1")
            .bind(user_id)
            .fetch_one(&pool)
            .await
            .expect("read deleted_at");
    assert!(deleted_at.is_some());

    assert_user_derived_data_purged(&pool, &state, user_id, &key).await;
}

#[sqlx::test(migrations = "../store/migrations")]
async fn delete_sync_token_purges_derived_tables_cancels_jobs_and_evicts_identity(pool: PgPool) {
    let (state, headers, user_id, key) =
        seed_user_with_derived_state(&pool, "home.example", 20, "me2", "tok-stop-sync").await;

    let Json(resp) = delete_sync_token(State(state.clone()), headers)
        .await
        .expect("delete_sync_token succeeds");
    assert!(!resp.sync_enabled);
    assert!(!resp.telemetry_opt_in);

    let (deleted_at, sync_enabled, telemetry_opt_in): (Option<time::OffsetDateTime>, bool, bool) =
        sqlx::query_as(
            "SELECT deleted_at, sync_enabled, telemetry_opt_in FROM app_user WHERE id = $1",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("read app_user");
    assert!(deleted_at.is_none());
    assert!(!sync_enabled);
    assert!(!telemetry_opt_in);

    assert_user_derived_data_purged(&pool, &state, user_id, &key).await;
}

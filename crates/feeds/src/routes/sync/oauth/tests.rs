//! Regression tests for the OAuth callback's account-identity check.

use super::*;
use crate::config::Config;
use nodus_store::crypto::TokenSealer;
use nodus_store::users;
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const KEY_B64: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

fn sealer() -> TokenSealer {
    TokenSealer::from_base64(KEY_B64).expect("valid test key")
}

/// The production client refuses loopback targets; tests that mount a mock server on
/// loopback opt out explicitly.
fn plain_client() -> reqwest::Client {
    reqwest::Client::builder().build().expect("test client")
}

fn test_config(token_enc_key: Option<TokenSealer>) -> Config {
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
        token_enc_key,
    }
}

async fn mount_identity(server: &MockServer, account_id: &str, acct: &str) {
    Mock::given(method("GET"))
        .and(path("/api/v1/accounts/verify_credentials"))
        .and(header("authorization", "Bearer exchanged-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": account_id,
            "acct": acct,
        })))
        .mount(server)
        .await;
}

#[tokio::test]
async fn a_token_verified_for_another_account_is_rejected() {
    let server = MockServer::start().await;
    mount_identity(&server, "99", "victim").await;
    let http = plain_client();

    let error =
        verify_token_for_account(&http, &server.uri(), "home.test", "10", "exchanged-token")
            .await
            .expect_err("a token for another account must be rejected");
    assert_eq!(error.code(), "account_mismatch");
}

#[tokio::test]
async fn a_token_verified_for_the_expected_account_is_accepted() {
    let server = MockServer::start().await;
    mount_identity(&server, "10", "me").await;
    let http = plain_client();

    verify_token_for_account(&http, &server.uri(), "home.test", "10", "exchanged-token")
        .await
        .expect("the expected account is accepted");
}

#[sqlx::test(migrations = "../store/migrations")]
async fn finish_authorization_refuses_a_mismatched_token_without_storing_it(pool: PgPool) {
    let server = MockServer::start().await;
    mount_identity(&server, "99", "victim").await;
    users::ensure_instance(&pool, "home.test")
        .await
        .expect("instance");
    let user = users::upsert(&pool, "home.test", "10", "me")
        .await
        .expect("user");
    let state = AppState::new(
        pool.clone(),
        test_config(Some(sealer())),
        Arc::new(nodus_cache::InMemoryCache::new()),
    );
    let http = plain_client();

    let error = finish_authorization(
        &state,
        &http,
        &server.uri(),
        "home.test",
        user.id,
        "exchanged-token",
    )
    .await
    .expect_err("mismatched token must be rejected");
    assert_eq!(error.code(), "account_mismatch");

    let (stored_fingerprint, sync_enabled): (Option<Vec<u8>>, bool) =
        sqlx::query_as("SELECT token_fingerprint, sync_enabled FROM app_user WHERE id = $1")
            .bind(user.id)
            .fetch_one(&pool)
            .await
            .expect("read app_user");
    assert!(
        stored_fingerprint.is_none(),
        "a mismatched token must not be stored"
    );
    assert!(!sync_enabled, "sync must stay off after a rejected token");

    let jobs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job WHERE subject_kind = 'user' AND subject_id = $1",
    )
    .bind(user.id.to_string())
    .fetch_one(&pool)
    .await
    .expect("count jobs");
    assert_eq!(jobs, 0, "no sync job may be queued for a rejected token");
}

#[sqlx::test(migrations = "../store/migrations")]
async fn finish_authorization_stores_a_token_for_the_matching_account(pool: PgPool) {
    let server = MockServer::start().await;
    mount_identity(&server, "10", "me").await;
    users::ensure_instance(&pool, "home.test")
        .await
        .expect("instance");
    let user = users::upsert(&pool, "home.test", "10", "me")
        .await
        .expect("user");
    let state = AppState::new(
        pool.clone(),
        test_config(Some(sealer())),
        Arc::new(nodus_cache::InMemoryCache::new()),
    );
    let http = plain_client();

    finish_authorization(
        &state,
        &http,
        &server.uri(),
        "home.test",
        user.id,
        "exchanged-token",
    )
    .await
    .expect("matching token is stored");

    let (stored_fingerprint, sync_enabled): (Option<Vec<u8>>, bool) =
        sqlx::query_as("SELECT token_fingerprint, sync_enabled FROM app_user WHERE id = $1")
            .bind(user.id)
            .fetch_one(&pool)
            .await
            .expect("read app_user");
    assert_eq!(
        stored_fingerprint,
        Some(fingerprint("exchanged-token").to_vec())
    );
    assert!(sync_enabled);

    let jobs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM job \
         WHERE subject_kind = 'user' AND subject_id = $1 AND status = 'pending'",
    )
    .bind(user.id.to_string())
    .fetch_one(&pool)
    .await
    .expect("count pending jobs");
    assert_eq!(jobs, 1, "a matching token queues the first sync");
}

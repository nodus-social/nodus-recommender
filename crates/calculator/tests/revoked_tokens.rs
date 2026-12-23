//! Regression tests for issue #22: a revoked pooled token must be cleared and the
//! handler must continue with the next healthy token for the host.

use std::sync::Arc;

use nodus_calculator::handlers::{
    Handler, RefreshAccount, RefreshConfig, RefreshProfile, RefreshPublic, SyncConfig,
};
use nodus_store::crypto::{TokenSealer, fingerprint};
use nodus_store::models::{Job, NewAccount};
use nodus_store::profiles::{self, EdgeKind};
use nodus_store::{accounts, jobs, users};
use sqlx::PgPool;
use uuid::Uuid;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const KEY_B64: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

fn sealer() -> Arc<TokenSealer> {
    Arc::new(TokenSealer::from_base64(KEY_B64).expect("valid test key"))
}

fn plain_client() -> reqwest::Client {
    reqwest::Client::builder().build().expect("test client")
}

fn account_json(id: i64, acct: &str) -> serde_json::Value {
    serde_json::json!({
        "id": id.to_string(),
        "acct": acct,
        "display_name": format!("Person {id}"),
        "note": "",
        "avatar": "",
        "header": "",
        "bot": false,
        "locked": false,
        "followers_count": 10,
        "following_count": 1,
        "statuses_count": 1,
        "last_status_at": null,
    })
}

fn status_json(id: &str, author_id: i64, author_acct: &str, host: &str) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "created_at": "2026-11-10T12:00:00.000Z",
        "content": format!("<p>post {id}</p>"),
        "visibility": "public",
        "account": account_json(author_id, author_acct),
        "favourites_count": 1,
        "reblogs_count": 0,
        "replies_count": 0,
        "favourited": false,
        "reblogged": false,
        "bookmarked": false,
        "url": format!("https://{host}/@{author_acct}/{id}"),
        "sensitive": false,
        "spoiler_text": "",
        "media_attachments": [],
        "mentions": [],
        "tags": [],
        "emojis": []
    })
}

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

async fn seed_token(
    pool: &PgPool,
    sealer: &TokenSealer,
    host: &str,
    instance_account_id: &str,
    raw_token: &str,
) -> Uuid {
    users::ensure_instance(pool, host).await.expect("instance");
    let user = users::upsert(pool, host, instance_account_id, instance_account_id)
        .await
        .expect("user");
    users::set_sync_token(
        pool,
        user.id,
        &sealer.seal(raw_token).expect("seal token"),
        &["read:follows".to_owned()],
        &fingerprint(raw_token),
    )
    .await
    .expect("store token");
    user.id
}

/// Makes `user_id` look recently used so the never-used revoked token is claimed first.
async fn stamp_used(pool: &PgPool, user_id: Uuid) {
    sqlx::query("UPDATE app_user SET token_last_used_at = now() WHERE id = $1")
        .bind(user_id)
        .execute(pool)
        .await
        .expect("stamp token");
}

async fn enqueue_and_claim(pool: &PgPool, kind: &str, subject_kind: &str, subject_id: &str) -> Job {
    let job = jobs::NewJob::pending(kind, 1, subject_kind, Some(subject_id.to_owned()));
    jobs::enqueue(pool, &job).await.expect("enqueue");
    let mut claimed = jobs::claim(pool, "test-worker", 1).await.expect("claim");
    assert_eq!(claimed.len(), 1);
    claimed.pop().expect("claimed job")
}

async fn assert_rotated(pool: &PgPool, revoked: Uuid, healthy: Uuid) {
    assert!(
        users::sync_material(pool, revoked)
            .await
            .expect("lookup")
            .is_none(),
        "the revoked token must be cleared from app_user"
    );
    assert!(
        users::sync_material(pool, healthy)
            .await
            .expect("lookup")
            .is_some(),
        "the healthy token must remain in the pool"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_account_rotates_past_a_revoked_pooled_token(pool: PgPool) {
    let server = MockServer::start().await;
    let host = server.uri().trim_start_matches("http://").to_owned();
    let sealer = sealer();
    let revoked = seed_token(&pool, &sealer, &host, "1", "revoked-account-token").await;
    let healthy = seed_token(&pool, &sealer, &host, "2", "healthy-account-token").await;
    stamp_used(&pool, healthy).await;

    accounts::upsert_many(&pool, &[new_account(&host, 42, "alice")])
        .await
        .expect("seed author");
    let author_id = accounts::find_id(&pool, &host, "42")
        .await
        .expect("lookup")
        .expect("author id");

    Mock::given(method("GET"))
        .and(path("/api/v1/accounts/42/statuses"))
        .and(header("authorization", "Bearer revoked-account-token"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v1/accounts/42/statuses"))
        .and(header("authorization", "Bearer healthy-account-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!([status_json("1001", 42, "alice", &host)])),
        )
        .expect(1)
        .mount(&server)
        .await;

    let handler = RefreshAccount::new(
        pool.clone(),
        RefreshConfig::new(sealer, 1_000.0)
            .with_scheme("http")
            .with_http_client(plain_client()),
    );
    let job = enqueue_and_claim(&pool, "refresh_account", "account", &author_id.to_string()).await;
    handler
        .run(&job)
        .await
        .expect("refresh_account succeeds with the healthy token");

    server.verify().await;
    assert_rotated(&pool, revoked, healthy).await;
    let written: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM status WHERE instance_host = $1 AND remote_id = '1001'",
    )
    .bind(&host)
    .fetch_one(&pool)
    .await
    .expect("count statuses");
    assert_eq!(written, 1, "the healthy token's page must be persisted");
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_public_rotates_past_a_revoked_pooled_token(pool: PgPool) {
    let server = MockServer::start().await;
    let host = server.uri().trim_start_matches("http://").to_owned();
    let sealer = sealer();
    let revoked = seed_token(&pool, &sealer, &host, "1", "revoked-public-token").await;
    let healthy = seed_token(&pool, &sealer, &host, "2", "healthy-public-token").await;
    stamp_used(&pool, healthy).await;

    Mock::given(method("GET"))
        .and(path("/api/v1/timelines/public"))
        .and(header("authorization", "Bearer revoked-public-token"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v1/timelines/public"))
        .and(header("authorization", "Bearer healthy-public-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!([status_json("900", 77, "dan", &host)])),
        )
        .expect(1)
        .mount(&server)
        .await;

    let handler = RefreshPublic::new(
        pool.clone(),
        RefreshConfig::new(sealer, 1_000.0)
            .with_scheme("http")
            .with_http_client(plain_client()),
    );
    let job = enqueue_and_claim(&pool, "refresh_public", "instance", &host).await;
    handler
        .run(&job)
        .await
        .expect("refresh_public succeeds with the healthy token");

    server.verify().await;
    assert_rotated(&pool, revoked, healthy).await;
    let written: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM status WHERE instance_host = $1 AND remote_id = '900'",
    )
    .bind(&host)
    .fetch_one(&pool)
    .await
    .expect("count statuses");
    assert_eq!(written, 1, "the healthy token's page must be persisted");
}

#[sqlx::test(migrations = "../store/migrations")]
async fn refresh_profile_rotates_past_a_revoked_pooled_token(pool: PgPool) {
    let server = MockServer::start().await;
    let host = server.uri().trim_start_matches("http://").to_owned();
    let sealer = sealer();
    let revoked = seed_token(&pool, &sealer, &host, "1", "revoked-profile-token").await;
    let healthy = seed_token(&pool, &sealer, &host, "2", "healthy-profile-token").await;
    stamp_used(&pool, healthy).await;

    accounts::upsert_many(&pool, &[new_account(&host, 42, "alice")])
        .await
        .expect("seed alice");
    let alice_id = accounts::find_id(&pool, &host, "42")
        .await
        .expect("lookup")
        .expect("alice id");

    Mock::given(method("GET"))
        .and(path("/api/v1/accounts/42/following"))
        .and(header("authorization", "Bearer revoked-profile-token"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v1/accounts/42/following"))
        .and(header("authorization", "Bearer healthy-profile-token"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!([account_json(101, "bob")])),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v1/accounts/42/followers"))
        .and(header("authorization", "Bearer healthy-profile-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!([account_json(102, "carol")])),
        )
        .expect(1)
        .mount(&server)
        .await;

    let handler = RefreshProfile::new(
        pool.clone(),
        SyncConfig::new(sealer, 1_000.0)
            .with_scheme("http")
            .with_http_client(plain_client()),
    );
    let job = enqueue_and_claim(&pool, "refresh_profile", "account", &alice_id.to_string()).await;
    handler
        .run(&job)
        .await
        .expect("refresh_profile succeeds with the healthy token");

    server.verify().await;
    assert_rotated(&pool, revoked, healthy).await;
    let bob_id = accounts::find_id(&pool, &host, "101")
        .await
        .expect("lookup")
        .expect("bob upserted");
    let edges = profiles::targets(&pool, alice_id, EdgeKind::Follow)
        .await
        .expect("targets");
    assert_eq!(edges, vec![bob_id]);
}

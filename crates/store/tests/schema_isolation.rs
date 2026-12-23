//! Regression tests for schema isolation when the engine shares a database with a host.

use std::time::Duration;

use nodus_store::{ENGINE_SCHEMA, engine_pool, migrate_into};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool};

async fn extension_schema(pool: &PgPool, extension: &str) -> String {
    sqlx::query_scalar(
        "SELECT namespace.nspname::text \
           FROM pg_extension AS installed \
           JOIN pg_namespace AS namespace ON namespace.oid = installed.extnamespace \
          WHERE installed.extname::text = $1",
    )
    .bind(extension)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|error| panic!("{extension} must be installed: {error}"))
}

#[sqlx::test(migrations = false)]
async fn migrate_into_installs_extensions_in_public_and_restores_host_search_path(
    pool_opts: PgPoolOptions,
    connect_opts: PgConnectOptions,
) {
    // One connection makes the host pool hand the same backend to `migrate_into` and the
    // query after it, so a leaked search_path cannot hide behind a fresh connection.
    let pool = pool_opts
        .max_connections(1)
        .connect_with(connect_opts)
        .await
        .expect("test pool");
    let before: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(&pool)
        .await
        .expect("read initial search_path");

    migrate_into(&pool, ENGINE_SCHEMA)
        .await
        .expect("migrate_into must apply the engine schema");

    let after: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(&pool)
        .await
        .expect("read search_path after migration");
    assert_eq!(
        after, before,
        "migrate_into must restore the host connection's search_path"
    );
    assert_eq!(
        extension_schema(&pool, "citext").await,
        "public",
        "citext must be installed in public, not the engine schema"
    );
    assert_eq!(
        extension_schema(&pool, "pg_trgm").await,
        "public",
        "pg_trgm must be installed in public, not the engine schema"
    );
}

#[sqlx::test(migrations = false)]
async fn engine_pool_runs_in_its_schema_with_extensions_in_public(pool: PgPool) {
    let url = pool.connect_options().to_url_lossy().to_string();
    let engine = engine_pool(&url, 1, ENGINE_SCHEMA)
        .await
        .expect("engine_pool on the test database");
    let current_schema: String = sqlx::query_scalar("SELECT current_schema()::text")
        .fetch_one(&engine)
        .await
        .expect("current schema on an engine connection");
    assert_eq!(current_schema, ENGINE_SCHEMA);
    assert_eq!(extension_schema(&engine, "citext").await, "public");
    assert_eq!(extension_schema(&engine, "pg_trgm").await, "public");
    engine.close().await;
}

#[sqlx::test]
async fn invalid_schema_names_are_rejected_before_connecting() {
    let unreachable = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_millis(50))
        .connect_lazy("postgres://nodus@127.0.0.1:1/nodus")
        .expect("a lazily connected pool is valid");
    let too_long = "a".repeat(64);
    let invalid = [
        "",
        "bad-schema",
        "bad schema",
        "1leading",
        "bad\"schema",
        "bad;schema",
        too_long.as_str(),
    ];
    for schema in invalid {
        let migrate_error = migrate_into(&unreachable, schema)
            .await
            .expect_err("migrate_into must reject an invalid schema name");
        assert!(
            matches!(migrate_error, sqlx::Error::Configuration(_)),
            "migrate_into({schema:?}) must validate before connecting, got {migrate_error:?}"
        );
        let engine_error = engine_pool("postgres://nodus@127.0.0.1:1/nodus", 1, schema)
            .await
            .expect_err("engine_pool must reject an invalid schema name");
        assert!(
            matches!(engine_error, sqlx::Error::Configuration(_)),
            "engine_pool({schema:?}) must validate before connecting, got {engine_error:?}"
        );
    }
}

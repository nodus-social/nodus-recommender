//! Persistence for the nodus recommendation service.
//!
//! This crate is the only place that speaks SQL. Everything above it (`nodus-feeds`,
//! `nodus-calculator`) works with the plain Rust rows in [`models`] and the functions in
//! [`users`], [`accounts`] and [`jobs`], so a query plan can be changed without
//! touching business logic — and a business rule can be read without reading SQL.
//! [`crypto`] seals the tokens we hold a copy of, [`retention`] and [`export`] are the two ends of the data lifecycle: the batched
//! deletes that keep the tables inside their size budget, and the per-user document
//! that hands a person everything we still hold.
//!
//! Two conventions matter throughout:
//!
//! * Queries are **runtime** (`sqlx::query_as`), not the `query!` macros. The service
//!   builds its filters dynamically (tier, host, affinity window), and compile-time
//!   macros cannot express that without a combinatorial set of statements.
//! * `citext` columns are selected as `::text`. `citext` exists so that hostnames and
//!   handles compare case-insensitively inside Postgres; sqlx has no codec for it, and
//!   casting keeps the Rust side plain `String`. Inserts rely on the implicit
//!   `text -> citext` assignment cast, which Postgres provides.
//!
//! The schema itself lives in `migrations/` and is applied by [`migrate`]. It is
//! append-only: a released migration is never edited, only followed.

#![forbid(unsafe_code)]

pub mod accounts;
pub mod affinity;
pub mod audience;
pub mod crypto;
pub mod events;
pub mod export;
pub mod feed;
pub mod feedback;
pub mod follow_through;
pub mod instances;
pub mod jobs;
pub mod models;
pub mod profiles;
pub mod reference;
pub mod retention;
pub mod similarity;
pub mod statuses;
pub mod sync_auth;
pub mod two_hop;
pub mod users;

use sqlx::postgres::{PgPool, PgPoolOptions};

/// Connect to Postgres and apply every pending migration.
///
/// # Errors
///
/// Returns the underlying [`sqlx::Error`] when the database is unreachable, when the
/// URL is malformed, or when a migration fails. A failed migration is fatal by
/// design: the service refuses to serve requests against a schema it does not
/// understand.
pub async fn connect_and_migrate(
    database_url: &str,
    max_connections: u32,
    connect_timeout: std::time::Duration,
) -> Result<PgPool, sqlx::Error> {
    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(connect_timeout)
        .connect(database_url)
        .await?;
    migrate(&pool).await?;
    Ok(pool)
}

/// Apply the embedded migrations.
///
/// # Errors
///
/// Returns a [`sqlx::Error`] if the migration table cannot be read or a migration
/// statement fails.
pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::migrate!("./migrations")
        .run(pool)
        .await
        .map_err(sqlx::Error::from)
}

/// Where the engine keeps its tables when it shares a database with its host.
///
/// The engine's `account` and `status` are its own mirrors, not the host's rows.
pub const ENGINE_SCHEMA: &str = "feeds";

/// A pool and a schema ready for engine work, with every connection resolving the
/// engine's tables first.
///
/// Both the HTTP surface and the calculator open the engine this way, so a deployment
/// that runs them apart from each other still sees one schema and one ledger.
///
/// # Errors
///
/// Returns a [`sqlx::Error`] if the pool cannot connect or the migrations fail.
pub async fn engine_pool(
    database_url: &str,
    max_connections: u32,
    schema: &str,
) -> Result<PgPool, sqlx::Error> {
    let statement = format!("SET search_path TO \"{schema}\", public");
    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .after_connect(move |connection, _meta| {
            let statement = statement.clone();
            Box::pin(async move {
                sqlx::query(&statement).execute(connection).await?;
                Ok(())
            })
        })
        .connect(database_url)
        .await?;
    migrate_into(&pool, schema).await?;
    Ok(pool)
}

/// Apply the embedded migrations inside one schema, ledger included.
///
/// The engine owns tables named `account`, `status` and `instance`. A host that already has
/// tables by those names — Nodus does, with different shapes — cannot share a schema, and
/// two migration histories cannot share one `_sqlx_migrations` table either. Both therefore
/// live under `schema`, which is created when it is missing.
///
/// # Errors
///
/// Returns a [`sqlx::Error`] if the schema cannot be created, the search path cannot be set
/// on the connection, or a migration statement fails.
pub async fn migrate_into(pool: &PgPool, schema: &str) -> Result<(), sqlx::Error> {
    if !schema
        .chars()
        .all(|letter| letter.is_ascii_alphanumeric() || letter == '_')
    {
        return Err(sqlx::Error::Configuration(
            format!("{schema:?} is not a schema name").into(),
        ));
    }

    let mut connection = pool.acquire().await?;
    // Two services starting at once both create the schema: `IF NOT EXISTS` is not atomic
    // against a concurrent creator, so the loser of the race gets a unique violation on
    // `pg_namespace` and continues.
    if let Err(error) = sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
        .execute(&mut *connection)
        .await
    {
        let duplicate = error
            .as_database_error()
            .is_some_and(|database| database.code().as_deref() == Some("23505"));
        if !duplicate {
            return Err(error);
        }
    }
    sqlx::query(&format!("SET search_path TO \"{schema}\", public"))
        .execute(&mut *connection)
        .await?;
    sqlx::migrate!("./migrations")
        .run(&mut *connection)
        .await
        .map_err(sqlx::Error::from)
}

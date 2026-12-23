//! Reads and writes for [`AppUser`].
//!
//! Every function takes a pool rather than a connection: the feed path issues a
//! handful of independent reads and does not need them in one transaction, while the
//! sync path does its bookkeeping per statement. Anything that must be atomic is
//! written as a single statement, which is also why most of these are one query.
//!
//! The directory keeps the row-level writes with the row vocabulary: this file
//! holds the column list and the plain `app_user` statements, [`sync`] holds the
//! sync material and the two statements that turn background sync on and off,
//! [`purge`] holds the deletion and consent-withdrawal transactions, and
//! [`token_pool`] holds the claim that schedules one token per instance. All
//! of it is re-exported here, so `users::…` callers did not move.

use crate::models::AppUser;
use sqlx::PgPool;
use uuid::Uuid;

mod purge;
mod sync;
mod token_pool;

pub use purge::{delete_account, revoke_sync, soft_delete};
pub use sync::{SyncMaterial, clear_sync_token, set_sync_token, sync_material};
pub use token_pool::{PooledToken, pick_token};

/// Columns of [`AppUser`], with `citext` narrowed to `text` for sqlx.
const USER_COLUMNS: &str = "id, instance_host::text AS instance_host, instance_account_id, \
     acct::text AS acct, sync_enabled, telemetry_opt_in, created_at, last_seen_at, deleted_at";

/// Make sure the `instance` row exists, so account and user rows can reference it.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn ensure_instance(pool: &PgPool, host: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO instance (host, last_contact_at) VALUES ($1, now()) \
         ON CONFLICT (host) DO UPDATE SET last_contact_at = now()",
    )
    .bind(host)
    .execute(pool)
    .await?;
    Ok(())
}

/// Insert the user if unknown, otherwise refresh `acct` and `last_seen_at`.
///
/// The unique key is `(instance_host, instance_account_id)`, not the handle: people
/// rename themselves, and a rename must not fork their recommendation history.
///
/// A soft-deleted identity is neither refreshed nor returned: the row stays
/// untouched for the retention sweep, so a still-valid token cannot resurrect an
/// account during its grace period.
///
/// # Errors
///
/// Propagates [`sqlx::Error`]; a missing `instance` row is a foreign-key violation
/// and therefore a caller bug. [`sqlx::Error::RowNotFound`] means the identity is
/// soft-deleted.
pub async fn upsert(
    pool: &PgPool,
    instance_host: &str,
    instance_account_id: &str,
    acct: &str,
) -> Result<AppUser, sqlx::Error> {
    let sql = format!(
        "INSERT INTO app_user (instance_host, instance_account_id, acct) VALUES ($1, $2, $3) \
         ON CONFLICT (instance_host, instance_account_id) \
         DO UPDATE SET acct = EXCLUDED.acct, last_seen_at = now() \
         WHERE app_user.deleted_at IS NULL \
         RETURNING {USER_COLUMNS}"
    );
    let user = sqlx::query_as::<_, AppUser>(&sql)
        .bind(instance_host)
        .bind(instance_account_id)
        .bind(acct)
        .fetch_optional(pool)
        .await?;
    user.ok_or(sqlx::Error::RowNotFound)
}

/// Look a non-deleted user up by row id.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn find_by_id(pool: &PgPool, user_id: Uuid) -> Result<Option<AppUser>, sqlx::Error> {
    let sql = format!("SELECT {USER_COLUMNS} FROM app_user WHERE id = $1 AND deleted_at IS NULL");
    sqlx::query_as::<_, AppUser>(&sql)
        .bind(user_id)
        .fetch_optional(pool)
        .await
}

/// Look a user up by the fingerprint of the bearer token presented on a request.
///
/// This is the hot path of every authenticated call, so it is a single indexed
/// comparison; the plaintext token is never stored, and the fingerprint is a prefix
/// of its SHA-256 so a leaked database cannot be replayed against an instance.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn find_by_token_fingerprint(
    pool: &PgPool,
    fingerprint: &[u8],
) -> Result<Option<AppUser>, sqlx::Error> {
    let sql = format!(
        "SELECT {USER_COLUMNS} FROM app_user \
         WHERE token_fingerprint = $1 AND deleted_at IS NULL"
    );
    sqlx::query_as::<_, AppUser>(&sql)
        .bind(fingerprint)
        .fetch_optional(pool)
        .await
}

/// Record a telemetry decision. Consent and sync are independent switches.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn set_telemetry_opt_in(
    pool: &PgPool,
    user_id: Uuid,
    opt_in: bool,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE app_user SET telemetry_opt_in = $2, \
             telemetry_opt_in_at = CASE WHEN $2 THEN now() ELSE NULL END \
         WHERE id = $1",
    )
    .bind(user_id)
    .bind(opt_in)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

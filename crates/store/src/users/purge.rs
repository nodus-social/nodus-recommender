//! Deleting a user, and purging everything derived from their token.
//!
//! Derived rows keyed by `app_user.id` go with the user, but the private graph is
//! keyed by `account.id`, because that is what similarity reads. Those rows have to
//! be deleted explicitly here: `app_user` cascading later would never reach them.

use sqlx::PgPool;
use uuid::Uuid;

/// Soft delete: the row survives for the grace period, the data does not.
///
/// Derived rows (`user_similarity`, `account_affinity`, the synced graph, queued
/// jobs) are removed by the caller's deletion job in the same transaction it uses
/// for the rest.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn soft_delete(pool: &PgPool, user_id: Uuid) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE app_user SET deleted_at = now(), access_token_enc = NULL, \
             token_scopes = NULL, token_fingerprint = NULL, sync_enabled = false \
         WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Soft-delete a user and purge all derived similarity, affinity, telemetry,
/// authorization state, synced graph and pending jobs in one transaction.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn delete_account(pool: &PgPool, user_id: Uuid) -> Result<(), sqlx::Error> {
    purge_user_state(pool, user_id, true, true).await
}

/// Clear a user's stored sync token, purge derived similarity/affinity rows and
/// the synced graph, cancel pending user jobs, and optionally clear telemetry
/// opt-in and events.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn revoke_sync(
    pool: &PgPool,
    user_id: Uuid,
    clear_telemetry: bool,
) -> Result<(), sqlx::Error> {
    purge_user_state(pool, user_id, false, clear_telemetry).await
}

async fn purge_user_state(
    pool: &PgPool,
    user_id: Uuid,
    soft_delete_user: bool,
    clear_telemetry: bool,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let account_id: Option<i64> = sqlx::query_scalar(
        "SELECT account.id \
         FROM app_user \
         JOIN account \
           ON account.instance_host = app_user.instance_host \
          AND account.remote_id = app_user.instance_account_id \
         WHERE app_user.id = $1",
    )
    .bind(user_id)
    .fetch_optional(&mut *tx)
    .await?;

    if soft_delete_user {
        sqlx::query(
            "UPDATE app_user SET deleted_at = COALESCE(deleted_at, now()), \
                 access_token_enc = NULL, token_scopes = NULL, token_fingerprint = NULL, \
                 sync_enabled = false, telemetry_opt_in = false, telemetry_opt_in_at = NULL \
             WHERE id = $1",
        )
        .bind(user_id)
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query(
            "UPDATE app_user SET access_token_enc = NULL, token_scopes = NULL, \
                 token_fingerprint = NULL, sync_enabled = false, \
                 telemetry_opt_in = CASE WHEN $2 THEN false ELSE telemetry_opt_in END, \
                 telemetry_opt_in_at = CASE WHEN $2 THEN NULL ELSE telemetry_opt_in_at END \
             WHERE id = $1",
        )
        .bind(user_id)
        .bind(clear_telemetry)
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query("DELETE FROM account_affinity WHERE user_id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM user_similarity WHERE user_id = $1 OR other_user_id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM reference_similarity WHERE user_id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;
    if soft_delete_user || clear_telemetry {
        sqlx::query("DELETE FROM interaction_event WHERE user_id = $1")
            .bind(user_id)
            .execute(&mut *tx)
            .await?;
        // `interaction_event` cascades from `recommendation_item`, so the two go
        // together: keeping telemetry while disabling sync must keep both.
        sqlx::query("DELETE FROM recommendation_item WHERE user_id = $1")
            .bind(user_id)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("DELETE FROM sync_authorization WHERE user_id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;

    if let Some(account_id) = account_id {
        sqlx::query("DELETE FROM follow_edge WHERE follower_id = $1 AND source = 'server_sync'")
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM engagement_edge WHERE actor_id = $1")
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM profile_edge WHERE account_id = $1 AND source = 'server_sync'")
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
    }

    sqlx::query(
        "UPDATE job SET status = 'cancelled', finished_at = now(), updated_at = now() \
         WHERE subject_kind = 'user' AND subject_id = $1::text AND status = 'pending'",
    )
    .bind(user_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(())
}

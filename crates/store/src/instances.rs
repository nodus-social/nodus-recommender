//! Reads for the `instance` table's crawl policy.

use sqlx::PgPool;

/// Whether policy forbids crawling `host`.
///
/// A host with no row yet is not blocked; [`crate::users::ensure_instance`] creates
/// the row on first contact. A non-null `blocked_at` is a permanent policy answer
/// until an operator clears it.
///
/// # Errors
///
/// Propagates [`sqlx::Error`].
pub async fn is_blocked(pool: &PgPool, host: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM instance WHERE host = $1 AND blocked_at IS NOT NULL)",
    )
    .bind(host)
    .fetch_one(pool)
    .await
}

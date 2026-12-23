//! Mapping instance and database failures onto the queue's retry vocabulary.

use std::time::Duration;

use nodus_client_core::Error as InstanceError;

use super::JobError;
use crate::handlers::{migration_refused, preference_refused, unsupported_capability};

/// Maps the instance's errors onto the queue's retry vocabulary.
///
/// 401/403/404 are permanent: the token is dead or the author is gone, and a retry
/// would spend the host's budget on the same answer. A 429 carries the instance's
/// own delay, which is also how `SYNC_MAX_RPS_PER_HOST` pressure surfaces — the
/// queue reschedules instead of the worker sleeping through a full budget.
pub(super) fn classify(error: InstanceError) -> JobError {
    match error {
        InstanceError::RateLimited { retry_after_s } => JobError::retry(
            Duration::from_secs(u64::from(retry_after_s.max(1))),
            format!("instance rate limit: retry after {retry_after_s}s"),
        ),
        InstanceError::Unauthorized => {
            JobError::permanent("401 from the instance: token revoked or scope removed")
        }
        InstanceError::Status {
            status: 403,
            message,
        } => JobError::permanent(format!(
            "403 from the instance: the account is gone or limited: {message}"
        )),
        InstanceError::Status {
            status: 404,
            message,
        } => JobError::permanent(format!(
            "404 from the instance: the account no longer exists: {message}"
        )),
        InstanceError::Status { status, message } => JobError::retry(
            Duration::from_secs(300),
            format!("instance answered {status}: {message}"),
        ),
        InstanceError::Transport(message) => {
            JobError::retry(Duration::from_secs(60), format!("transport: {message}"))
        }
        InstanceError::Decode(message) => JobError::retry(
            Duration::from_secs(300),
            format!("unexpected response shape: {message}"),
        ),
        InstanceError::Unsupported(feature) => {
            JobError::permanent(format!("unsupported operation: {feature}"))
        }
        InstanceError::UnsupportedCapability { feature, verb } => {
            unsupported_capability(feature, verb)
        }
        InstanceError::PreferenceRefused(refusal) => preference_refused(&refusal),
        InstanceError::MigrationRefused(refusal) => migration_refused(&refusal),
    }
}

/// A failed write is retried: the fetch succeeded, so throwing the page away
/// would spend the host's budget on it again later.
pub(super) fn database(error: &sqlx::Error) -> JobError {
    JobError::retry(Duration::from_secs(30), format!("database: {error}"))
}

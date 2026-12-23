//! Parsing an account's `acct` origin and mapping the origin's failures.

use std::time::Duration;

use nodus_client_core::Error as InstanceError;
use nodus_client_core::model::Account as InstanceAccount;
use nodus_core::is_plausible_host;
use nodus_store::models::NewAccount;
use tracing::warn;

use super::{BACKOFF, JobError};
use crate::handlers::account::{parse_last_status_at, saturating_count};
use crate::handlers::{migration_refused, preference_refused, unsupported_capability};

/// Where an account's `acct` says it lives.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum AcctOrigin<'a> {
    /// A local handle: no `@host` suffix.
    Local,
    /// A remote handle with a plausible public DNS origin (lower-cased).
    Remote { user: &'a str, host: String },
    /// A handle whose origin is not a plausible public DNS name.
    Invalid(String),
}

/// Split a federated `user@host` and validate the origin as a public DNS name.
pub(super) fn remote_acct(acct: &str) -> AcctOrigin<'_> {
    let Some((user, host)) = acct.split_once('@') else {
        return AcctOrigin::Local;
    };
    if user.is_empty() || host.is_empty() || !is_plausible_host(host) {
        return AcctOrigin::Invalid(host.to_owned());
    }
    AcctOrigin::Remote {
        user,
        host: host.to_ascii_lowercase(),
    }
}

/// Maps an unauthenticated `account_lookup` failure on a remote origin onto `JobError`.
pub(super) fn classify_origin_lookup(error: InstanceError) -> JobError {
    match error {
        InstanceError::RateLimited { retry_after_s } => JobError::retry(
            Duration::from_secs(u64::from(retry_after_s.max(1))),
            "the instance asked us to slow down",
        ),
        InstanceError::Unauthorized => {
            JobError::permanent("401 from the instance: remote lookup rejected")
        }
        InstanceError::Status {
            status: status @ (403 | 404),
            message,
        } => JobError::permanent(format!(
            "{status} from the instance: remote account cannot be resolved: {message}"
        )),
        InstanceError::Unsupported(feature) => {
            JobError::permanent(format!("unsupported operation: {feature}"))
        }
        InstanceError::UnsupportedCapability { feature, verb } => {
            unsupported_capability(feature, verb)
        }
        InstanceError::PreferenceRefused(refusal) => preference_refused(&refusal),
        InstanceError::MigrationRefused(refusal) => migration_refused(&refusal),
        InstanceError::Status { .. } | InstanceError::Transport(_) | InstanceError::Decode(_) => {
            JobError::retry(
                BACKOFF,
                format!("the remote account could not be resolved: {error}"),
            )
        }
    }
}

/// Maps a crawled instance account into a store upsert row under `host`.
pub(super) fn to_new_account(host: &str, account: &InstanceAccount) -> Option<NewAccount> {
    let remote_id = account.id.trim();
    if remote_id.is_empty() {
        warn!(acct = %account.acct, "skipping an account with an empty id");
        return None;
    }
    Some(NewAccount {
        instance_host: host.to_owned(),
        remote_id: remote_id.to_owned(),
        acct: account.acct.clone(),
        display_name: (!account.display_name.is_empty()).then(|| account.display_name.clone()),
        followers_count: saturating_count(account.followers_count),
        following_count: saturating_count(account.following_count),
        last_status_at: parse_last_status_at(account.last_status_at.as_deref()),
        bot: account.bot,
        locked: account.locked,
        discoverable: account.discoverable,
        indexable: account.indexable,
        noindex: account.noindex,
    })
}

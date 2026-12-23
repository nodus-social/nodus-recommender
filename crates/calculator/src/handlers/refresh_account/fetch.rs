//! The page walk behind `refresh_account`.
//!
//! [`run`] resolves the account's instance identity, spends one pooled token on
//! the host, walks the account's statuses and writes what is publicly readable.
//! [`map_status`] is the pure part — visibility, counts, language and timestamp —
//! and is what the unit tests exercise without a database.

use std::time::Duration;

use nodus_cache::Budget;
use nodus_client_core::model::{LocalId, PageParams};
use nodus_client_core::{Error as InstanceError, InstanceApi};
use nodus_core::is_plausible_host;
use nodus_store::models::Account;
use nodus_store::statuses::{self, NewStatus};
use nodus_store::{accounts, instances, users};
use sqlx::PgPool;
use tracing::{info, warn};

use super::budget;
use super::error::database;
use super::transport::{misskey_transport, public_transport};
use super::{JobError, RefreshConfig};
use crate::handlers::token_pool::TokenPool;

pub(super) use super::error::classify;
pub(crate) use super::status::map_status;
pub(crate) use super::transport::transport_with_bucket;

/// How long to wait before retrying when the host has no usable token.
///
/// The scheduler will enqueue the account again; five minutes is a compromise
/// between a token refill and re-reading a whole TTL sweep.
const NO_TOKEN_RETRY: Duration = Duration::from_secs(300);

/// Fetch and store one account's recent public statuses.
///
/// Returns the number of rows written. The account's `last_fetched_at` is stamped
/// even when the instance returned nothing, because the sweep that schedules this
/// job reads that column.
///
/// # Errors
///
/// [`JobError::Permanent`] when the account is gone or the instance refuses the
/// token; [`JobError::Retry`] for transport failures, rate limits, a database
/// error, and a pool with no token for the host.
pub(super) async fn run(
    pool: &PgPool,
    config: &RefreshConfig,
    budget: &dyn Budget,
    account_id: i64,
) -> Result<u64, JobError> {
    let Some(account) = accounts::get(pool, account_id)
        .await
        .map_err(|error| database(&error))?
    else {
        return Err(JobError::permanent(format!(
            "account {account_id} no longer exists"
        )));
    };

    if let Some((user, origin)) = remote_acct(&account.acct) {
        if instances::is_blocked(pool, &origin)
            .await
            .map_err(|error| database(&error))?
        {
            warn!(
                account = account_id,
                host = %origin,
                "skipping blocked origin instance; trying the home instance"
            );
        } else {
            match refresh_remote(pool, config, budget, &account, user, &origin).await {
                Ok(written) => {
                    statuses::mark_account_fetched(pool, account_id)
                        .await
                        .map_err(|error| database(&error))?;
                    info!(
                        account = account_id,
                        host = %origin,
                        fetched = written,
                        "refresh_account finished from the author's instance"
                    );
                    return Ok(written);
                }
                Err(error) => warn!(
                    account = account_id,
                    host = %origin,
                    ?error,
                    "origin refresh failed; trying the home instance"
                ),
            }
        }
    }

    if instances::is_blocked(pool, &account.instance_host)
        .await
        .map_err(|error| database(&error))?
    {
        return Err(JobError::permanent(format!(
            "instance `{}` is blocked; refresh_account will not crawl it",
            account.instance_host
        )));
    }

    let (batch, avatar) = fetch_home(pool, config, budget, &account).await?;

    let written = statuses::upsert_many_for_days(pool, &batch, config.post_retention_days)
        .await
        .map_err(|error| database(&error))?;
    if let Some(avatar) = avatar {
        accounts::set_avatar(pool, account_id, &avatar)
            .await
            .map_err(|error| database(&error))?;
    }
    statuses::mark_account_fetched(pool, account_id)
        .await
        .map_err(|error| database(&error))?;

    info!(
        account = account_id,
        host = %account.instance_host,
        fetched = batch.len(),
        written,
        "refresh_account finished"
    );
    Ok(written)
}

/// Reads the account's statuses from its home instance with a rotating pooled token.
///
/// A 401 clears the dead token and continues with the next one; the run only fails
/// once no usable token remains for the host.
async fn fetch_home(
    pool: &PgPool,
    config: &RefreshConfig,
    budget: &dyn Budget,
    account: &Account,
) -> Result<(Vec<NewStatus>, Option<String>), JobError> {
    let mut tokens = TokenPool::new(pool, config.sealer.as_ref(), &account.instance_host);
    let mut revoked = false;
    loop {
        let Some(token) = tokens.next().await.map_err(|error| database(&error))? else {
            return Err(JobError::retry(
                NO_TOKEN_RETRY,
                if revoked {
                    format!(
                        "every token for host {} was revoked; the refresh waits for a new one",
                        account.instance_host
                    )
                } else {
                    format!(
                        "no token for host {}; the refresh waits for one",
                        account.instance_host
                    )
                },
            ));
        };
        let (api, bucket) = transport_with_bucket(&account.instance_host, &token, config)?;
        let author = LocalId(account.remote_id.clone());
        match walk(
            &api,
            &author,
            &account.instance_host,
            &bucket,
            account.id,
            config,
            budget,
            false,
        )
        .await
        {
            Ok(result) => return Ok(result),
            Err(WalkError::Revoked) => {
                tokens.revoke(&token).await;
                revoked = true;
            }
            Err(WalkError::Fatal(error)) => return Err(error),
        }
    }
}

/// The `user@host` an account actually lives on, when it is not local.
///
/// The acct is instance-provided text, so the origin is returned only when it is a
/// plausible public DNS name. An IP literal, port, userinfo or internal suffix is
/// treated like a local handle: the refresh falls back to the home instance and
/// never turns the origin into an outbound request.
pub(super) fn remote_acct(acct: &str) -> Option<(&str, String)> {
    let (user, host) = acct.split_once('@')?;
    if user.is_empty() || !is_plausible_host(host) {
        return None;
    }
    Some((user, host.to_ascii_lowercase()))
}

/// Read the canonical posts from the author's own instance, without a token.
///
/// Mastodon exposes public statuses unauthenticated. That makes the recommender
/// independent of the home instance's cache and of a pooled token for every host.
async fn refresh_remote(
    pool: &PgPool,
    config: &RefreshConfig,
    budget: &dyn Budget,
    account: &Account,
    user: &str,
    origin: &str,
) -> Result<u64, JobError> {
    users::ensure_instance(pool, origin)
        .await
        .map_err(|error| database(&error))?;
    let api = public_transport(origin, config)?;
    budget::acquire(budget, origin, budget::PUBLIC_BUCKET).await?;
    let (remote, batch, avatar) = match api.account_lookup(user).await {
        Ok(remote) => {
            let author = LocalId(remote.id.clone());
            let (batch, avatar) = walk(
                &api,
                &author,
                origin,
                budget::PUBLIC_BUCKET,
                account.id,
                config,
                budget,
                true,
            )
            .await
            .map_err(walk_fatal)?;
            (remote, batch, avatar)
        }
        Err(InstanceError::Status { status: 404, .. }) => {
            tokio::time::sleep(config.request_interval).await;
            budget::acquire(budget, origin, budget::PUBLIC_BUCKET).await?;
            let api = misskey_transport(origin, config)?;
            let remote = match api.account_lookup(user).await {
                Ok(remote) => remote,
                Err(error) => {
                    budget::hold_if_rate_limited(budget, origin, &error).await;
                    return Err(classify(error));
                }
            };
            let author = LocalId(remote.id.clone());
            let (batch, avatar) = walk(
                &api,
                &author,
                origin,
                budget::PUBLIC_BUCKET,
                account.id,
                config,
                budget,
                true,
            )
            .await
            .map_err(walk_fatal)?;
            (remote, batch, avatar)
        }
        Err(error) => {
            budget::hold_if_rate_limited(budget, origin, &error).await;
            return Err(classify(error));
        }
    };
    accounts::set_origin_id(pool, account.id, &remote.id)
        .await
        .map_err(|error| database(&error))?;

    let mut fresh = Vec::with_capacity(batch.len());
    for row in &batch {
        if !statuses::update_by_url_for_days(pool, row, config.post_retention_days)
            .await
            .map_err(|error| database(&error))?
        {
            fresh.push(row.clone());
        }
    }
    statuses::upsert_many_for_days(pool, &fresh, config.post_retention_days)
        .await
        .map_err(|error| database(&error))?;
    if let Some(avatar) = avatar {
        accounts::set_avatar(pool, account.id, &avatar)
            .await
            .map_err(|error| database(&error))?;
    }
    Ok(u64::try_from(batch.len()).unwrap_or(u64::MAX))
}

/// Why the page walk stopped: a revoked pooled token (rotate) or a job failure.
#[derive(Debug)]
enum WalkError {
    /// A 401 from the instance: the token is dead.
    Revoked,
    /// Any other failure, already mapped for the queue.
    Fatal(JobError),
}

/// Maps a walk failure on an unauthenticated origin onto `JobError`.
fn walk_fatal(error: WalkError) -> JobError {
    match error {
        WalkError::Revoked => classify(InstanceError::Unauthorized),
        WalkError::Fatal(error) => error,
    }
}

/// Walks at most `max_pages` pages, enforcing the shared budget and sleeping between requests.
#[expect(
    clippy::too_many_arguments,
    reason = "shares the host, bucket, budget, and pacing across authenticated and remote walks"
)]
async fn walk<I>(
    api: &I,
    author: &LocalId,
    instance_host: &str,
    bucket: &str,
    account_id: i64,
    config: &RefreshConfig,
    budget: &dyn Budget,
    pause_before_first: bool,
) -> Result<(Vec<NewStatus>, Option<String>), WalkError>
where
    I: InstanceApi<Error = InstanceError>,
{
    let mut params = PageParams::first(config.page_size);
    let mut batch = Vec::new();
    let mut avatar = None;

    for page in 0..config.max_pages {
        if page > 0 || pause_before_first {
            tokio::time::sleep(config.request_interval).await;
        }
        budget::acquire(budget, instance_host, bucket)
            .await
            .map_err(WalkError::Fatal)?;
        let result = match api.account_statuses(author, params).await {
            Ok(result) => result,
            Err(error) => {
                budget::hold_if_rate_limited(budget, instance_host, &error).await;
                return Err(match error {
                    InstanceError::Unauthorized => WalkError::Revoked,
                    other => WalkError::Fatal(classify(other)),
                });
            }
        };
        if result.items.is_empty() {
            break;
        }
        if avatar.is_none() {
            avatar = result
                .items
                .iter()
                .find(|status| !status.account.avatar.trim().is_empty())
                .map(|status| status.account.avatar.clone());
        }
        batch.extend(
            result
                .items
                .iter()
                .filter_map(|status| map_status(instance_host, account_id, status)),
        );
        let Some(cursor) = result.next_max_id else {
            break;
        };
        params = PageParams::after(cursor, config.page_size);
    }

    Ok((batch, avatar))
}

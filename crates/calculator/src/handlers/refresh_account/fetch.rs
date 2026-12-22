//! The page walk behind `refresh_account`.
//!
//! [`run`] resolves the account's instance identity, spends one pooled token on
//! the host, walks the account's statuses and writes what is publicly readable.
//! [`map_status`] is the pure part — visibility, counts, language and timestamp —
//! and is what the unit tests exercise without a database.

use std::time::Duration;

use nodus_cache::Budget;
use nodus_client_core::model::{
    LocalId, MediaAttachment, MediaKind, PageParams, Status, Visibility,
};
use nodus_client_core::{Error as InstanceError, InstanceApi};
use nodus_core::is_plausible_host;
use nodus_mastodon::{HttpInstance, ReqwestTransport};
use nodus_misskey::MisskeyInstance;
use nodus_shared::{PostEmoji, PostMedia};
use nodus_store::models::Account;
use nodus_store::statuses::{self, NewStatus};
use nodus_store::{accounts, instances, users};
use sqlx::PgPool;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tracing::{info, warn};

use super::budget;
use super::{JobError, RefreshConfig};
use crate::handlers::{migration_refused, preference_refused, unsupported_capability};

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

    let sealed = pick_token(pool, &account.instance_host).await?;
    let (api, bucket) = transport_with_bucket(&account.instance_host, &sealed, config)?;
    let author = LocalId(account.remote_id.clone());
    let (batch, avatar) = walk(
        &api,
        &author,
        &account.instance_host,
        &bucket,
        account.id,
        config,
        budget,
        false,
    )
    .await?;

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
            .await?;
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
            .await?;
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

/// Chooses the token that may read this host's public statuses.
///
/// The pool is shared, so a 401 on one token must not stop the run; the caller
/// only needs *a* token whose owner consented to background reads.
async fn pick_token(pool: &PgPool, host: &str) -> Result<Vec<u8>, JobError> {
    let Some(pooled) = users::pick_token(pool, host, &[])
        .await
        .map_err(|error| database(&error))?
    else {
        return Err(JobError::retry(
            NO_TOKEN_RETRY,
            format!("no token for host {host}; the refresh waits for one"),
        ));
    };
    Ok(pooled.access_token_enc)
}

/// Opens a sealed token and builds the transport for one instance.
pub(crate) fn public_transport(
    host: &str,
    config: &RefreshConfig,
) -> Result<HttpInstance, JobError> {
    let instance = config.instance(host).map_err(|error| {
        JobError::permanent(format!("`{host}` is not a usable instance: {error}"))
    })?;
    Ok(HttpInstance::with_client(
        &instance,
        String::new(),
        config.client(),
    ))
}

/// Build the Misskey client for an origin that is not Mastodon.
pub(crate) fn misskey_transport(
    host: &str,
    config: &RefreshConfig,
) -> Result<MisskeyInstance<ReqwestTransport>, JobError> {
    let instance = config.instance(host).map_err(|error| {
        JobError::permanent(format!("`{host}` is not a usable instance: {error}"))
    })?;
    Ok(MisskeyInstance::with_transport(
        &instance,
        String::new(),
        ReqwestTransport::with_client(config.client()),
    ))
}

pub(crate) fn transport_with_bucket(
    host: &str,
    sealed: &[u8],
    config: &RefreshConfig,
) -> Result<(HttpInstance, String), JobError> {
    let secret = config.sealer.open(sealed).map_err(|error| {
        // One corrupt row must not make the account permanently unrefreshable;
        // the pool rotates, and the next attempt may pick a healthy token.
        JobError::retry(
            NO_TOKEN_RETRY,
            format!("a pooled token for {host} cannot be decrypted: {error}"),
        )
    })?;
    let bucket = budget::secret_bucket(&secret);
    let instance = config.instance(host).map_err(|error| {
        JobError::permanent(format!("`{host}` is not a usable instance: {error}"))
    })?;
    Ok((
        HttpInstance::with_client(&instance, secret, config.client()),
        bucket,
    ))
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
) -> Result<(Vec<NewStatus>, Option<String>), JobError>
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
        budget::acquire(budget, instance_host, bucket).await?;
        let result = match api.account_statuses(author, params).await {
            Ok(result) => result,
            Err(error) => {
                budget::hold_if_rate_limited(budget, instance_host, &error).await;
                return Err(classify(error));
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

/// Keep one status if it is publicly readable, as a row the store can write.
///
/// A status whose id or timestamp does not parse is dropped rather than failing
/// the page: one malformed item must not cost the whole sweep. Counts saturate at
/// `i32::MAX` because the table stores `integer`; a broken counter is visibly
/// wrong instead of silently zero.
///
/// The SDK's [`Status`] does not model Mastodon's `language` field yet, so the
/// nullable column is left empty here; adding it to the model is a one-line change
/// once the transports parse it.
pub(crate) fn map_status(
    instance_host: &str,
    account_id: i64,
    status: &Status,
) -> Option<NewStatus> {
    if !matches!(status.visibility, Visibility::Public | Visibility::Unlisted) {
        return None;
    }
    // Verbatim, never hashed: the id has to survive a round trip to the instance.
    let remote_id = status.id.clone();
    if remote_id.trim().is_empty() {
        return None;
    }
    let published_at = OffsetDateTime::parse(&status.created_at, &Rfc3339).ok()?;

    Some(NewStatus {
        instance_host: instance_host.to_owned(),
        remote_id,
        account_id,
        content: status.content.clone(),
        visibility: status.visibility.as_str().to_owned(),
        favourites_count: count(status.favourites_count),
        reblogs_count: count(status.reblogs_count),
        replies_count: count(status.replies_count),
        language: None,
        published_at,
        url: status.url.clone(),
        media: status.media_attachments.iter().map(post_media).collect(),
        sensitive: status.sensitive,
        spoiler_text: status.spoiler_text.clone(),
        emojis: status.emojis.iter().map(post_emoji).collect(),
    })
}

/// The wire shape keeps Mastodon's `type` spelling between the two structs.
fn post_media(media: &MediaAttachment) -> PostMedia {
    PostMedia {
        id: media.id.clone(),
        kind: match media.kind {
            MediaKind::Image => "image",
            MediaKind::Video => "video",
            MediaKind::Gifv => "gifv",
            MediaKind::Audio => "audio",
            MediaKind::Unknown => "unknown",
        }
        .to_owned(),
        url: media.url.clone(),
        preview_url: media.preview_url.clone(),
        description: media.description.clone(),
        blurhash: media.blurhash.clone(),
        meta_width: media.meta_width,
        meta_height: media.meta_height,
    }
}

fn post_emoji(emoji: &nodus_client_core::model::CustomEmoji) -> PostEmoji {
    PostEmoji {
        shortcode: emoji.shortcode.clone(),
        url: emoji.url.clone(),
        static_url: emoji.static_url.clone(),
    }
}

/// A `u64` counter narrowed to the table's `integer` column, saturating.
fn count(value: u64) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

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
fn database(error: &sqlx::Error) -> JobError {
    JobError::retry(Duration::from_secs(30), format!("database: {error}"))
}

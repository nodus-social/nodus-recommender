//! Who is calling, and how do we know.
//!
//! Nodus holds no accounts of its own. The caller proves who they are by
//! presenting the access token they already have for their instance, and we learn
//! their identity by asking that instance. A token is opaque, so the request also
//! has to say *which* instance to ask — hence the `X-Instance-Host` header.
//!
//! Verification is cached for ten minutes keyed by the instance host and token's
//! fingerprint. That is
//! the compromise between authenticity (an instance call per request would triple
//! our latency and spend the user's rate limit) and revocation (a revoked token is
//! honoured for at most ten minutes, and any 401 from the instance clears the entry
//! immediately).
//!
//! [`credentials`] parses what the request presents (`Authorization` and
//! `X-Instance-Host`), [`headers`] names the header and validates the host it
//! carries, and this file verifies the token against the instance and resolves it
//! to a `app_user` row. The two public types and the header constant are
//! re-exported here so `crate::auth::…` paths keep working.

use axum::http::header;
use serde::Deserialize;

use crate::error::ApiError;
use crate::state::{AppState, Identity};
use nodus_store::crypto::verification_fingerprint;

mod credentials;
mod headers;

pub use credentials::Credentials;

/// A verified caller: their representation in our database.
#[derive(Debug)]
pub struct Authenticated {
    /// Row in `app_user`, created on first sight.
    pub user: nodus_store::models::AppUser,
    /// The credentials the request presented, for handlers that echo settings back.
    pub credentials: Credentials,
}

/// Verify the presented token and resolve it to a user row.
///
/// # Errors
///
/// [`ApiError::Unauthorized`] when the instance rejects the token,
/// [`ApiError::Gone`] with `account_deleted` when the identity belongs to a
/// soft-deleted account still inside its grace period,
/// [`ApiError::Unavailable`] when the instance cannot be reached or is rate limiting
/// us, and [`ApiError::Internal`] for database failures.
pub async fn authenticate(
    state: &AppState,
    credentials: Credentials,
) -> Result<Authenticated, ApiError> {
    let normalized_host = credentials.instance_host.trim().to_ascii_lowercase();
    let key = verification_fingerprint(&normalized_host, credentials.token.expose());
    let identity = match state.identities.get(&key).await {
        Some(cached) if cached.instance_host == normalized_host => cached,
        other => {
            if let Some(cached) = other {
                tracing::warn!(
                    cached_host = %cached.instance_host,
                    requested_host = %normalized_host,
                    "cached identity instance_host mismatch; re-verifying token"
                );
            }
            let verified = verify_at_instance(state, &credentials).await?;
            state.identities.insert(key, verified.clone()).await;
            verified
        }
    };
    nodus_store::users::ensure_instance(&state.pool, &credentials.instance_host).await?;
    let user = match nodus_store::users::upsert(
        &state.pool,
        &credentials.instance_host,
        &identity.instance_account_id,
        &identity.acct,
    )
    .await
    {
        Ok(user) => user,
        Err(sqlx::Error::RowNotFound) => {
            return Err(ApiError::Gone {
                code: "account_deleted",
                message: "this account was deleted and is no longer served".to_owned(),
            });
        }
        Err(error) => return Err(error.into()),
    };
    Ok(Authenticated { user, credentials })
}

#[derive(Debug, Deserialize)]
struct VerifyResponse {
    /// Mastodon sends account ids as strings; treating them as numbers is exactly the
    /// kind of thing to get wrong when a field happens to be numeric today.
    id: String,
    acct: String,
}

async fn verify_at_instance(
    state: &AppState,
    credentials: &Credentials,
) -> Result<Identity, ApiError> {
    let host = credentials.instance_host.as_str();
    if !headers::is_plausible_host(host) {
        return Err(ApiError::bad_request(
            "invalid_instance_header",
            "X-Instance-Host must be a bare host name such as mastodon.social",
        ));
    }
    verify_token_at(
        &state.http,
        &format!("https://{host}"),
        host,
        credentials.token.expose(),
    )
    .await
}

/// Ask an instance who `token` belongs to.
///
/// `instance_base` is the instance's root URL (`https://host` in production); tests
/// pass a mock server's URL so the verification path runs without TLS.
pub(crate) async fn verify_token_at(
    http: &reqwest::Client,
    instance_base: &str,
    host: &str,
    token: &str,
) -> Result<Identity, ApiError> {
    let url = format!("{instance_base}/api/v1/accounts/verify_credentials");
    let response = http
        .get(&url)
        .bearer_auth(token)
        .header(header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|error| {
            tracing::warn!(
                host = %host,
                error = %error,
                "instance unreachable while verifying a token"
            );
            ApiError::unavailable("instance_unreachable", 30)
        })?;

    match response.status().as_u16() {
        200 => {
            let body: VerifyResponse = response.json().await.map_err(|error| {
                tracing::warn!(
                    host = %host,
                    error = %error,
                    "instance returned an unreadable verify_credentials body"
                );
                ApiError::unavailable("instance_unreachable", 30)
            })?;
            let instance_account_id = opaque_id(&body.id).ok_or_else(|| {
                tracing::warn!(
                    host = %host,
                    id = %body.id,
                    "instance returned an unusable account id"
                );
                ApiError::unavailable("instance_unreachable", 30)
            })?;
            Ok(Identity {
                instance_host: host.trim().to_ascii_lowercase(),
                instance_account_id,
                acct: body.acct,
            })
        }
        401 | 403 | 404 => Err(ApiError::Unauthorized),
        429 => {
            let retry_after_s = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(30);
            Err(ApiError::unavailable(
                "instance_rate_limited",
                retry_after_s,
            ))
        }
        status => {
            tracing::warn!(
                host = %host,
                status,
                "instance failed while verifying a token"
            );
            Err(ApiError::unavailable("instance_unreachable", 30))
        }
    }
}

/// The instance's own id, verbatim.
///
/// Opaque on purpose: Mastodon prints numbers, nodus prints ULIDs, and the value is only
/// ever handed back to the instance that minted it. Parsing it here is what made a nodus
/// login fail with `instance_unreachable`, so nothing is parsed; a value that cannot be
/// an id (blank, whitespace, absurdly long) is rejected instead.
fn opaque_id(raw: &str) -> Option<String> {
    let id = raw.trim();
    if id.is_empty() || id.len() > 64 || id.chars().any(char::is_whitespace) {
        return None;
    }
    Some(id.to_owned())
}

#[cfg(test)]
mod tests;

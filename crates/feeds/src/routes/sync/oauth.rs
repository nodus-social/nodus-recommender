//! The authorization-code handshake that gives background sync its own token.
//!
//! Background sync does not borrow the web client's token (D37). The client asks
//! [`start_sync_authorization`] to register Nodus on the caller's instance and mint a
//! short-lived `state`; the user approves on their instance; [`sync_callback`]
//! exchanges the code for a token and only stores it after verifying that the token
//! belongs to the account that started the flow.

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use nodus_store::crypto::fingerprint;

use super::SYNC_SCOPE;
use crate::auth::{Credentials, authenticate};
use crate::error::ApiError;
use crate::state::{AppState, Identity};

/// What the client needs in order to send the user to their instance.
#[derive(Debug, serde::Serialize)]
pub struct SyncAuthorization {
    /// The instance's authorize URL for our own application.
    pub url: String,
}

/// The query string the instance sends back.
#[derive(Debug, serde::Deserialize)]
pub struct CallbackParams {
    /// The authorization code.
    pub code: String,
    /// The `state` we minted when the user started.
    pub state: String,
}

/// How long a started authorization may take to come back.
const STATE_TTL_MINUTES: i32 = 10;

/// `POST /api/v1/sync/authorize` — start authorizing Nodus itself on the caller's
/// instance.
///
/// Background sync does not borrow the web client's token (D37). The client asks here,
/// the user approves on their instance, and the token that arrives at the callback is
/// scoped to what the service actually does: read.
///
/// # Errors
///
/// [`ApiError::Unauthorized`] when the caller's own token is rejected,
/// [`ApiError::Unavailable`] when the instance cannot be reached or refuses to register
/// the application, [`ApiError::Internal`] for database or sealing failures.
pub async fn start_sync_authorization(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<SyncAuthorization>, ApiError> {
    let credentials = Credentials::from_headers(&headers)?;
    let caller = authenticate(&state, credentials).await?;
    let host = caller.user.instance_host.clone();
    let app = app_for(&state, &host).await?;
    let minted = uuid::Uuid::new_v4().simple().to_string();
    nodus_store::sync_auth::start(
        &state.pool,
        &minted,
        &caller.user.id,
        &host,
        STATE_TTL_MINUTES,
    )
    .await?;
    let url = format!(
        "https://{host}/oauth/authorize?response_type=code&client_id={}&redirect_uri={}&scope={}&state={}",
        encode_component(&app.client_id),
        encode_component(&app.redirect_uri),
        encode_component(SYNC_SCOPE),
        encode_component(&minted),
    );
    tracing::info!(user = %caller.user.acct, "background sync authorization started");
    Ok(Json(SyncAuthorization { url }))
}

/// `GET /api/v1/sync/callback` — the instance's answer, turned into a stored token.
///
/// Public by necessity: the redirect carries no bearer token, so the `state` is the
/// credential. It is single-use and expires (see `nodus_store::sync_auth::take`), and
/// it only ever names a user — the session is not created here, it is *continued*.
/// The exchanged token is verified against the instance before it is stored, so a
/// browser signed into another account cannot attach that account's token to the user
/// who started the flow.
///
/// # Errors
///
/// [`ApiError::BadRequest`] with `unknown_state` for a `state` we did not mint or one
/// that expired, `account_mismatch` when the token belongs to another account,
/// `code_rejected` when the instance refuses the code, [`ApiError::Unavailable`] when
/// the exchange or verification fails, [`ApiError::Internal`] for database or sealing
/// failures.
pub async fn sync_callback(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<CallbackParams>,
) -> Result<axum::response::Redirect, ApiError> {
    let Some((user_id, host)) = nodus_store::sync_auth::take(&state.pool, &params.state).await?
    else {
        return Err(ApiError::bad_request(
            "unknown_state",
            "This authorization link has expired or was already used. Start it again from settings.",
        ));
    };
    let sealer = state
        .config
        .token_enc_key
        .as_ref()
        .ok_or_else(|| ApiError::unavailable("sync_disabled", 3600))?;
    let app = app_for(&state, &host).await?;
    let client_secret = sealer.open(&app.client_secret).map_err(|error| {
        tracing::error!(error = %error, "opening the application secret failed");
        ApiError::Internal(crate::error::anyhow_detail::Detail(error.to_string()))
    })?;
    let token = exchange_code(&state.http, &host, &app, &client_secret, &params.code).await?;
    let instance_base = format!("https://{host}");
    finish_authorization(&state, &state.http, &instance_base, &host, user_id, &token).await?;
    tracing::info!(%host, "background sync authorized");
    let origin = state
        .config
        .web_origins
        .first()
        .cloned()
        .unwrap_or_else(|| state.config.public_base_url.clone());
    Ok(axum::response::Redirect::to(&format!(
        "{origin}/settings?sync=authorized"
    )))
}

/// Refuses to store an exchanged token until it proves it belongs to `user_id`'s
/// account on `host`, then seals it, stores it, and queues the first sync.
///
/// `instance_base` is the instance's root URL (`https://host` in production); tests
/// pass a mock server URL so the verification path runs without TLS.
async fn finish_authorization(
    state: &AppState,
    http: &reqwest::Client,
    instance_base: &str,
    host: &str,
    user_id: uuid::Uuid,
    token: &str,
) -> Result<(), ApiError> {
    let user = nodus_store::users::find_by_id(&state.pool, user_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    if !user.instance_host.eq_ignore_ascii_case(host) {
        tracing::warn!(
            user = %user.id,
            expected_host = %user.instance_host,
            actual_host = %host,
            "sync authorization host does not match the user"
        );
        return Err(account_mismatch());
    }
    verify_token_for_account(http, instance_base, host, &user.instance_account_id, token).await?;
    let sealer = state
        .config
        .token_enc_key
        .as_ref()
        .ok_or_else(|| ApiError::unavailable("sync_disabled", 3600))?;
    let encrypted = sealer.seal(token).map_err(|error| {
        tracing::error!(error = %error, "sealing a token failed");
        ApiError::Internal(crate::error::anyhow_detail::Detail(error.to_string()))
    })?;
    let scopes = vec![SYNC_SCOPE.to_owned()];
    let stored = nodus_store::users::set_sync_token(
        &state.pool,
        user_id,
        &encrypted,
        &scopes,
        &fingerprint(token),
    )
    .await?;
    if !stored {
        return Err(ApiError::NotFound);
    }
    nodus_store::jobs::enqueue(&state.pool, &nodus_store::jobs::NewJob::sync_user(&user_id))
        .await?;
    Ok(())
}

/// Verifies `token` at `instance_base` and refuses it unless it belongs to
/// `expected_account_id`.
async fn verify_token_for_account(
    http: &reqwest::Client,
    instance_base: &str,
    host: &str,
    expected_account_id: &str,
    token: &str,
) -> Result<(), ApiError> {
    let verified = crate::auth::verify_token_at(http, instance_base, host, token).await?;
    ensure_identity_matches(expected_account_id, &verified)
}

fn ensure_identity_matches(expected_account_id: &str, verified: &Identity) -> Result<(), ApiError> {
    if verified.instance_account_id != expected_account_id {
        tracing::warn!(
            host = %verified.instance_host,
            expected_account_id = %expected_account_id,
            actual_account_id = %verified.instance_account_id,
            "exchanged token belongs to a different account"
        );
        return Err(account_mismatch());
    }
    Ok(())
}

fn account_mismatch() -> ApiError {
    ApiError::bad_request(
        "account_mismatch",
        "The account you authorized does not match the account that started background sync. Start again from settings.",
    )
}

/// The application for `host`, registering one when there is none.
///
/// Registration is per instance and cached forever: the secret is not rotatable from
/// our side, so re-registering on every click would leak applications the user never
/// approved.
async fn app_for(
    state: &AppState,
    host: &str,
) -> Result<nodus_store::sync_auth::InstanceApp, ApiError> {
    if let Some(app) = nodus_store::sync_auth::app(&state.pool, host).await? {
        return Ok(app);
    }
    let sealer = state
        .config
        .token_enc_key
        .as_ref()
        .ok_or_else(|| ApiError::unavailable("sync_disabled", 3600))?;
    let redirect_uri = format!("{}/api/v1/sync/callback", state.config.public_base_url);
    let registered = register_app(&state.http, host, &redirect_uri).await?;
    let sealed_secret = sealer.seal(&registered.client_secret).map_err(|error| {
        tracing::error!(error = %error, "sealing the application secret failed");
        ApiError::Internal(crate::error::anyhow_detail::Detail(error.to_string()))
    })?;
    nodus_store::sync_auth::put_app(
        &state.pool,
        host,
        &registered.client_id,
        &sealed_secret,
        &redirect_uri,
    )
    .await?;
    Ok(nodus_store::sync_auth::InstanceApp {
        client_id: registered.client_id,
        client_secret: sealed_secret,
        redirect_uri,
    })
}

/// What `POST /api/v1/apps` answers.
#[derive(Debug, serde::Deserialize)]
struct RegisteredApp {
    client_id: String,
    client_secret: String,
}

/// What `POST /oauth/token` answers.
#[derive(Debug, serde::Deserialize)]
struct IssuedToken {
    access_token: String,
}

/// Registers Nodus as an application on `host`.
async fn register_app(
    http: &reqwest::Client,
    host: &str,
    redirect_uri: &str,
) -> Result<RegisteredApp, ApiError> {
    let form = [
        ("client_name", "Nodus".to_owned()),
        ("redirect_uris", redirect_uri.to_owned()),
        ("scopes", SYNC_SCOPE.to_owned()),
        ("website", "https://github.com/nodus-social".to_owned()),
    ];
    let response = http
        .post(format!("https://{host}/api/v1/apps"))
        .header(reqwest::header::CONTENT_TYPE, FORM_CONTENT_TYPE)
        .body(urlencode(&form))
        .send()
        .await
        .map_err(|error| {
            tracing::warn!(%host, %error, "registering the application failed");
            ApiError::unavailable("instance_unreachable", 60)
        })?;
    if !response.status().is_success() {
        tracing::warn!(%host, status = %response.status(), "the instance refused the application");
        return Err(ApiError::unavailable("instance_refused_app", 3600));
    }
    response.json::<RegisteredApp>().await.map_err(|error| {
        tracing::warn!(%host, %error, "the application answer did not parse");
        ApiError::unavailable("instance_bad_response", 60)
    })
}

/// Exchanges an authorization code for the token background sync will use.
async fn exchange_code(
    http: &reqwest::Client,
    host: &str,
    app: &nodus_store::sync_auth::InstanceApp,
    client_secret: &str,
    code: &str,
) -> Result<String, ApiError> {
    let form = [
        ("grant_type", "authorization_code".to_owned()),
        ("code", code.to_owned()),
        ("client_id", app.client_id.clone()),
        ("client_secret", client_secret.to_owned()),
        ("redirect_uri", app.redirect_uri.clone()),
        ("scope", SYNC_SCOPE.to_owned()),
    ];
    let response = http
        .post(format!("https://{host}/oauth/token"))
        .header(reqwest::header::CONTENT_TYPE, FORM_CONTENT_TYPE)
        .body(urlencode(&form))
        .send()
        .await
        .map_err(|error| {
            tracing::warn!(%host, %error, "exchanging the code failed");
            ApiError::unavailable("instance_unreachable", 60)
        })?;
    if !response.status().is_success() {
        tracing::warn!(%host, status = %response.status(), "the token exchange was refused");
        return Err(ApiError::bad_request(
            "code_rejected",
            "The instance refused the authorization code.",
        ));
    }
    response
        .json::<IssuedToken>()
        .await
        .map(|issued| issued.access_token)
        .map_err(|error| {
            tracing::warn!(%host, %error, "the token answer did not parse");
            ApiError::unavailable("instance_bad_response", 60)
        })
}

/// The content type of every form this file sends.
const FORM_CONTENT_TYPE: &str = "application/x-www-form-urlencoded";

/// Joins a form into a request body.
fn urlencode(form: &[(&str, String)]) -> String {
    form.iter()
        .map(|(key, value)| format!("{}={}", encode_component(key), encode_component(value)))
        .collect::<Vec<_>>()
        .join("&")
}

/// Percent-encodes one query-string component.
///
/// Hand-written because this file needs exactly one encoding rule (RFC 3986 unreserved
/// characters pass through, everything else is `%XX`) and a URL library for one
/// function would be a dependency the rest of the service does not use.
fn encode_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(byte));
            }
            other => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push('%');
                out.push(char::from(HEX[usize::from(other >> 4)]));
                out.push(char::from(HEX[usize::from(other & 0x0f)]));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests;

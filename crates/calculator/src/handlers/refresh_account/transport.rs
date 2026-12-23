//! Building the instance transports used by the refresh crawlers.

use nodus_mastodon::{HttpInstance, ReqwestTransport};
use nodus_misskey::MisskeyInstance;

use super::{JobError, RefreshConfig};
use crate::handlers::token_pool::Token;

/// Builds the unauthenticated transport for one instance.
pub(super) fn public_transport(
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
pub(super) fn misskey_transport(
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

/// Builds the authenticated transport and budget bucket from an opened token.
pub(crate) fn transport_with_bucket(
    host: &str,
    token: &Token,
    config: &RefreshConfig,
) -> Result<(HttpInstance, String), JobError> {
    let instance = config.instance(host).map_err(|error| {
        JobError::permanent(format!("`{host}` is not a usable instance: {error}"))
    })?;
    Ok((
        HttpInstance::with_client(&instance, token.secret.clone(), config.client()),
        token.bucket(),
    ))
}

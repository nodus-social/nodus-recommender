//! Pooled-token rotation shared by the crawlers.
//!
//! D23 schedules a token per instance rather than per job, so a 401 on one token
//! must not stop the run: the dead token is cleared from `app_user` and the next
//! healthy token for the same host continues. [`TokenPool`] keeps the exclusion
//! list that makes the rotation terminate and the owner id that says whose consent
//! to clear.

use core::fmt;
use std::time::Duration;

use nodus_store::crypto::{TokenSealer, fingerprint as token_fingerprint};
use nodus_store::users;
use sqlx::PgPool;
use tracing::warn;
use uuid::Uuid;

use super::JobError;
use super::budget::fingerprint_bucket;

/// Why a token was retired from this run.
#[derive(Debug)]
pub(crate) enum Retired {
    /// A 401: the token is dead and must be cleared.
    Revoked,
    /// A 429: the token is fine, the host is not, for `Retry-After` seconds.
    RateLimited(Duration),
}

/// A token-level failure, separated from a job-level one.
#[derive(Debug)]
pub(crate) enum AttemptError {
    /// Drop this token and pick the next one.
    Retired(Retired),
    /// Stop the job; every token would hit the same thing.
    Fatal(JobError),
}

/// One token opened for a request, with the owner and fingerprint needed to
/// clear or exclude it if the instance rejects it.
pub(crate) struct Token {
    /// The `app_user` whose consent this token carries; cleared on a 401.
    pub(crate) owner: Uuid,
    /// Plaintext bearer token, held only for the length of a crawl.
    pub(crate) secret: String,
    /// SHA-256 of `secret`, from the store's `fingerprint`; names the budget
    /// bucket and the `app_user.token_fingerprint` row.
    pub(crate) fingerprint: [u8; 32],
}

impl Token {
    /// A token from its owner and plaintext secret.
    pub(crate) fn new(owner: Uuid, secret: String) -> Self {
        let fingerprint = token_fingerprint(&secret);
        Self {
            owner,
            secret,
            fingerprint,
        }
    }

    /// The token half of the D23 budget key, `budget:<instance_host>:<hex>`.
    pub(crate) fn bucket(&self) -> String {
        fingerprint_bucket(&self.fingerprint)
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never let the bearer token reach a log line through a `{:?}`.
        f.debug_struct("Token")
            .field("owner", &self.owner)
            .field("fingerprint", &self.bucket())
            .finish_non_exhaustive()
    }
}

/// A rotation over one host's pooled tokens for the length of one run.
///
/// Every retirement adds a fingerprint to `excluded`, which `pick_token` never
/// returns, so a run that keeps seeing 401s ends with `next` returning `None`
/// instead of retrying the same dead rows forever.
pub(crate) struct TokenPool<'a> {
    pool: &'a PgPool,
    sealer: &'a TokenSealer,
    host: &'a str,
    excluded: Vec<[u8; 32]>,
}

impl<'a> TokenPool<'a> {
    /// A rotation over `host`'s pooled tokens, with nothing excluded yet.
    pub(crate) fn new(pool: &'a PgPool, sealer: &'a TokenSealer, host: &'a str) -> Self {
        Self {
            pool,
            sealer,
            host,
            excluded: Vec::new(),
        }
    }

    /// Claims the next token for `host`, skipping any retired in this run.
    ///
    /// A row that cannot be decrypted is excluded rather than ending the run:
    /// one corrupt copy must not stop the other tokens for the host.
    ///
    /// # Errors
    ///
    /// Propagates [`sqlx::Error`] from the token claim.
    pub(crate) async fn next(&mut self) -> Result<Option<Token>, sqlx::Error> {
        loop {
            let Some(pooled) = users::pick_token(self.pool, self.host, &self.excluded).await?
            else {
                return Ok(None);
            };
            let secret = match self.sealer.open(&pooled.access_token_enc) {
                Ok(secret) => secret,
                Err(error) => {
                    warn!(
                        owner = %pooled.user_id,
                        host = self.host,
                        %error,
                        "excluding a pooled token that cannot be decrypted"
                    );
                    self.excluded.push(pooled.token_fingerprint);
                    continue;
                }
            };
            return Ok(Some(Token {
                owner: pooled.user_id,
                secret,
                fingerprint: pooled.token_fingerprint,
            }));
        }
    }

    /// Clears `token` after the instance rejected it and drops it from this run.
    pub(crate) async fn revoke(&mut self, token: &Token) {
        warn!(
            owner = %token.owner,
            host = self.host,
            "clearing a revoked pooled token"
        );
        if let Err(error) = users::clear_sync_token(self.pool, token.owner).await {
            warn!(%error, "could not clear the revoked token");
        }
        self.exclude(token);
    }

    /// Drops `token` from this run without clearing it (e.g. after a 429).
    pub(crate) fn exclude(&mut self, token: &Token) {
        self.excluded.push(token.fingerprint);
    }
}

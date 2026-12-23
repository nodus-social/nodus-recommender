//! `refresh_profile` — a crawled follow graph, and the similarity it makes possible.
//!
//! The recommender compares *profiles*, not users ([`nodus_store::profiles`]). One page
//! of a public follow list is enough to place an account among its peers, and the result
//! is worth having even when the account is not one of ours: it becomes a neighbour, and
//! its follows become candidates for the user who does hold it.
//!
//! Three bounds keep this inside the operator's comfort zone, because a crawler that can
//! walk the fediverse breadth-first will eventually do exactly that:
//!
//! 1. **One page per run.** [`nodus_client_core::model::PageParams::first`] stops at the
//!    configured page size; the next pass starts again rather than following the cursor
//!    into somebody's 4 000 follows.
//! 2. **Only accounts somebody needs.** The enqueue side reads
//!    [`profiles::needing_graph`], which asks for accounts a user we serve already
//!    follows or already carries affinity for.
//! 3. **A private graph is answered once.** `hide_collections` accounts are marked
//!    fetched on the attempt, so they are not asked again for a week.
//!
//! Similarity here is plain cosine over the three public signals, with the weights
//! [`nodus_client_core::similarity`] already assumes. It deliberately skips that module's IDF
//! weighting: IDF needs a corpus-wide frequency table, and this pass sees one page.

use core::future::Future;
use core::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use nodus_cache::Budget;
use nodus_store::models::Job;
use nodus_store::profiles::{self, EdgeKind, EdgeSource};
use sqlx::PgPool;
use tracing::{debug, info};

use super::{Handler, JobError, SyncConfig, budget};

mod crawl;
mod origin;
mod similarity;

#[cfg(test)]
mod tests;

/// How long to wait when the instance asked us to slow down.
pub(super) const BACKOFF: Duration = Duration::from_secs(300);
/// How long to wait when the database itself was the problem.
const DATABASE_BACKOFF: Duration = Duration::from_secs(60);

/// A database failure that says nothing about the work: retry rather than give up.
fn database(error: &sqlx::Error) -> JobError {
    JobError::retry(
        DATABASE_BACKOFF,
        format!("the database rejected the pass: {error}"),
    )
}

/// Crawls one account's public follow graph and re-derives its neighbours.
#[derive(Debug)]
pub struct RefreshProfile {
    pool: PgPool,
    config: SyncConfig,
    budget: Arc<dyn Budget>,
}

/// The account row this handler needs, and nothing else.
#[derive(Debug, sqlx::FromRow)]
struct Target {
    instance_host: String,
    /// The id `instance_host` printed for the account: what the graph joins match on.
    remote_id: String,
    /// The id on the account's own instance, once a lookup has learned it.
    origin_id: Option<String>,
    acct: String,
    follows_private: bool,
}

impl RefreshProfile {
    /// A handler bound to one pool and one pacing config.
    #[must_use]
    pub fn new(pool: PgPool, config: SyncConfig) -> Self {
        let budget = budget::resolve_budget(config.budget.clone(), config.effective_rps());
        Self {
            pool,
            config,
            budget,
        }
    }

    /// Reads the account, or `None` when it has been deleted since the job was queued.
    async fn target(&self, account_id: i64) -> Result<Option<Target>, sqlx::Error> {
        sqlx::query_as::<_, Target>(
            "SELECT instance_host::text AS instance_host, remote_id, origin_id, \
             acct::text AS acct, follows_private FROM account WHERE id = $1",
        )
        .bind(account_id)
        .fetch_optional(&self.pool)
        .await
    }
}

impl Handler for RefreshProfile {
    fn kind(&self) -> &'static str {
        "refresh_profile"
    }

    fn run<'a>(
        &'a self,
        job: &'a Job,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobError>> + Send + 'a>> {
        Box::pin(async move {
            let Some(raw) = job.subject_id.as_deref() else {
                return Err(JobError::permanent("refresh_profile has no subject_id"));
            };
            let account_id = raw.parse::<i64>().map_err(|error| {
                JobError::permanent(format!("subject_id `{raw}` is not an account id: {error}"))
            })?;

            let Some(target) = self
                .target(account_id)
                .await
                .map_err(|error| database(&error))?
            else {
                return Err(JobError::permanent(format!(
                    "account {account_id} no longer exists"
                )));
            };

            if target.follows_private {
                // A permanent answer: marking it stops the next pass from spending a
                // request to learn the same thing.
                profiles::mark_fetched(&self.pool, account_id)
                    .await
                    .map_err(|error| database(&error))?;
                debug!(
                    account = account_id,
                    "the follow graph is private; nothing to crawl"
                );
                return Ok(());
            }

            let edges = self.crawl(&target, account_id).await?;
            let written = profiles::replace_edges(
                &self.pool,
                account_id,
                EdgeSource::PublicFollow,
                &edges
                    .iter()
                    .map(|target| (EdgeKind::Follow, *target))
                    .collect::<Vec<_>>(),
            )
            .await
            .map_err(|error| database(&error))?;
            profiles::mark_fetched(&self.pool, account_id)
                .await
                .map_err(|error| database(&error))?;

            let rows = self.neighbours(account_id).await?;
            profiles::replace_similarity(&self.pool, account_id, &rows)
                .await
                .map_err(|error| database(&error))?;
            let candidates = self.contribute(account_id, &rows).await?;

            info!(
                account = account_id,
                edges = written,
                neighbours = rows.len(),
                candidates,
                "profile refreshed"
            );
            Ok(())
        })
    }
}

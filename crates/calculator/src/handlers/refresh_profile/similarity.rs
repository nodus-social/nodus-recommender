//! Similarity over the crawled follow graph, and the candidates it feeds.

use std::collections::{HashMap, HashSet};

use nodus_store::affinity;
use nodus_store::profiles::{self, EdgeKind, SimilarityRow};

use super::{JobError, RefreshProfile, database};

/// How many accounts sharing an edge are compared in one pass.
const PEER_LIMIT: i64 = 200;
/// How many neighbours are stored per account.
const MAX_SIMILAR: usize = 50;
/// Below this, two accounts that share one follow are noise, not neighbours.
const MIN_SIMILARITY: f32 = 0.05;
/// How many candidates one profile pass may contribute.
const CANDIDATE_LIMIT: usize = 200;
/// The weights [`nodus_client_core::similarity`] uses, minus the signals a crawl cannot see.
const W_CO_FOLLOW: f32 = 0.55;
const W_CO_BOOST: f32 = 0.15;
const W_CO_REPLY: f32 = 0.10;

impl RefreshProfile {
    /// Compares the subject against the accounts that share an edge with it.
    pub(super) async fn neighbours(&self, account_id: i64) -> Result<Vec<SimilarityRow>, JobError> {
        let mine = self.sets(account_id).await?;
        let mut rows = Vec::new();

        for peer in profiles::peers_sharing(&self.pool, account_id, PEER_LIMIT)
            .await
            .map_err(|error| database(&error))?
        {
            let theirs = self.sets(peer).await?;
            let co_follow = cosine(&mine[0], &theirs[0]);
            let co_boost = cosine(&mine[1], &theirs[1]);
            let co_reply = cosine(&mine[2], &theirs[2]);
            // Normalised by the weights that apply, so an account with no visible boosts
            // is not punished for a signal it never had the chance to show.
            let score = (W_CO_FOLLOW * co_follow + W_CO_BOOST * co_boost + W_CO_REPLY * co_reply)
                / (W_CO_FOLLOW + W_CO_BOOST + W_CO_REPLY);
            if score >= MIN_SIMILARITY {
                rows.push(SimilarityRow {
                    peer_id: peer,
                    score,
                    co_follow,
                    co_boost,
                    co_reply,
                });
            }
        }

        rows.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.peer_id.cmp(&right.peer_id))
        });
        rows.truncate(MAX_SIMILAR);
        Ok(rows)
    }

    /// One account's edges, as `[follows, boosts, replies]`.
    async fn sets(&self, account_id: i64) -> Result<[HashSet<i64>; 3], JobError> {
        let follows = profiles::targets(&self.pool, account_id, EdgeKind::Follow)
            .await
            .map_err(|error| database(&error))?;
        let boosts = profiles::targets(&self.pool, account_id, EdgeKind::Boost)
            .await
            .map_err(|error| database(&error))?;
        let replies = profiles::targets(&self.pool, account_id, EdgeKind::Reply)
            .await
            .map_err(|error| database(&error))?;
        Ok([
            follows.into_iter().collect(),
            boosts.into_iter().collect(),
            replies.into_iter().collect(),
        ])
    }

    /// Turns the neighbours' follows into candidates for whoever holds this account.
    ///
    /// A crawled account has no owner and contributes nothing here; it still becomes a
    /// neighbour for the accounts that are ours, which is the whole point.
    pub(super) async fn contribute(
        &self,
        account_id: i64,
        rows: &[SimilarityRow],
    ) -> Result<u64, JobError> {
        let Some(user_id) = profiles::owner(&self.pool, account_id)
            .await
            .map_err(|error| database(&error))?
        else {
            return Ok(0);
        };
        if rows.is_empty() {
            return Ok(0);
        }

        let own: HashSet<i64> = self.sets(account_id).await?[0].clone();
        let mut weights: HashMap<i64, f32> = HashMap::new();
        for row in rows {
            let follows = profiles::targets(&self.pool, row.peer_id, EdgeKind::Follow)
                .await
                .map_err(|error| database(&error))?;
            for target in follows {
                if target == account_id || own.contains(&target) {
                    continue;
                }
                *weights.entry(target).or_insert(0.0) += row.score;
            }
        }
        if weights.is_empty() {
            return Ok(0);
        }

        let mut candidates: Vec<affinity::AffinityRow> = weights
            .into_iter()
            .map(|(account_id, weight)| affinity::AffinityRow {
                account_id,
                // Several neighbours following the same account is evidence, not a
                // reason to exceed one: the score is a share, not a sum.
                affinity: weight.min(1.0),
                support: 1,
                sources: vec!["similar_user".to_owned()],
            })
            .collect();
        candidates.sort_by(|left, right| {
            right
                .affinity
                .total_cmp(&left.affinity)
                .then_with(|| left.account_id.cmp(&right.account_id))
        });
        candidates.truncate(CANDIDATE_LIMIT);

        affinity::merge_for_user(&self.pool, user_id, &candidates)
            .await
            .map_err(|error| database(&error))
    }
}

/// Cosine similarity between two sets of ids.
///
/// Binary weights on purpose: the crawl knows *that* a follow exists, not how much it
/// matters, and inventing a weight from a count would make a prolific account look
/// twice as similar to everyone.
#[expect(
    clippy::cast_precision_loss,
    reason = "a profile of more than 16 million edges would lose precision; the crawl \
              stops at one page, so this is documentation rather than a risk"
)]
pub(super) fn cosine(left: &HashSet<i64>, right: &HashSet<i64>) -> f32 {
    if left.is_empty() || right.is_empty() {
        return 0.0;
    }
    let shared = left.intersection(right).count() as f32;
    let size = (left.len() as f32 * right.len() as f32).sqrt();
    shared / size
}

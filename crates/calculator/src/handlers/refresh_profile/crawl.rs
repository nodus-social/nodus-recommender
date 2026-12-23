//! Walking one account's follow list, with token rotation for local crawls.

use std::time::Duration;

use nodus_client_core::model::{LocalId, Page, PageParams};
use nodus_client_core::{Error as InstanceError, InstanceApi, SyncApi};
use nodus_mastodon::HttpInstance;
use nodus_store::models::NewAccount;
use nodus_store::{accounts, instances, users};

use super::origin::{AcctOrigin, classify_origin_lookup, remote_acct, to_new_account};
use super::{BACKOFF, JobError, RefreshProfile, Target, budget, database};
use crate::handlers::token_pool::TokenPool;

impl RefreshProfile {
    /// Resolves the account id to query on `origin`, persisting a newly looked-up `remote_id`.
    /// Returns `(remote_id, made_network_request)`.
    async fn resolve_remote_id(
        &self,
        api: &HttpInstance,
        host: &str,
        bucket: &str,
        account_id: i64,
        user: &str,
        cached: Option<&str>,
    ) -> Result<(String, bool), JobError> {
        if let Some(remote_id) = cached.map(str::trim).filter(|id| !id.is_empty()) {
            return Ok((remote_id.to_owned(), false));
        }
        budget::acquire(&*self.budget, host, bucket).await?;
        let remote = match api.account_lookup(user).await {
            Ok(remote) => remote,
            Err(error) => {
                budget::hold_if_rate_limited(&*self.budget, host, &error).await;
                return Err(classify_origin_lookup(error));
            }
        };
        accounts::set_origin_id(&self.pool, account_id, &remote.id)
            .await
            .map_err(|error| database(&error))?;
        Ok((remote.id, true))
    }

    /// One page of the subject's follow list, as local edge targets.
    pub(super) async fn crawl(
        &self,
        target: &Target,
        account_id: i64,
    ) -> Result<Vec<i64>, JobError> {
        let remote = match remote_acct(&target.acct) {
            AcctOrigin::Local => None,
            AcctOrigin::Remote { user, host } => Some((user, host)),
            AcctOrigin::Invalid(origin) => {
                return Err(JobError::permanent(format!(
                    "`{origin}` is not a valid instance origin for account `{}`",
                    target.acct
                )));
            }
        };
        if instances::is_blocked(&self.pool, &target.instance_host)
            .await
            .map_err(|error| database(&error))?
        {
            return Err(JobError::permanent(format!(
                "instance `{}` is blocked; refresh_profile will not crawl it",
                target.instance_host
            )));
        }
        match remote {
            Some((user, host)) => self.crawl_remote(target, account_id, user, host).await,
            None => self.crawl_local(target, account_id).await,
        }
    }

    /// Crawls a local account with the host's token pool, rotating past revoked tokens.
    async fn crawl_local(&self, target: &Target, account_id: i64) -> Result<Vec<i64>, JobError> {
        let host = target.instance_host.as_str();
        let me = LocalId(target.remote_id.clone());
        let mut tokens = TokenPool::new(&self.pool, self.config.sealer.as_ref(), host);
        let mut revoked = false;

        loop {
            let Some(token) = tokens.next().await.map_err(|error| database(&error))? else {
                return Err(JobError::retry(
                    BACKOFF,
                    if revoked {
                        format!(
                            "every pooled token for `{host}` was revoked; the profile crawl waits"
                        )
                    } else {
                        format!("no token is available for `{host}`; the profile crawl waits")
                    },
                ));
            };
            let instance = self.config.instance(host).map_err(|error| {
                JobError::permanent(format!("`{host}` is not a usable instance: {error}"))
            })?;
            let api =
                HttpInstance::with_client(&instance, token.secret.clone(), self.config.client());
            let bucket = token.bucket();
            budget::acquire(&*self.budget, host, &bucket).await?;

            let page = match api
                .following(&me, PageParams::first(self.config.page_size))
                .await
            {
                Ok(page) => page,
                Err(InstanceError::Unauthorized) => {
                    tokens.revoke(&token).await;
                    revoked = true;
                    continue;
                }
                Err(InstanceError::RateLimited { retry_after_s }) => {
                    let delay = Duration::from_secs(u64::from(retry_after_s.max(1)));
                    budget::hold(&*self.budget, host, delay).await;
                    return Err(JobError::retry(delay, "the instance asked us to slow down"));
                }
                Err(error) => {
                    return Err(JobError::retry(
                        BACKOFF,
                        format!("the follow list could not be read: {error}"),
                    ));
                }
            };

            return self
                .finish_crawl(host, &api, &bucket, &me, account_id, page)
                .await;
        }
    }

    /// Crawls a remote account on its own instance, without a token.
    async fn crawl_remote(
        &self,
        target: &Target,
        account_id: i64,
        user: &str,
        host: String,
    ) -> Result<Vec<i64>, JobError> {
        if instances::is_blocked(&self.pool, &host)
            .await
            .map_err(|error| database(&error))?
        {
            return Err(JobError::permanent(format!(
                "instance `{host}` is blocked; refresh_profile will not crawl it"
            )));
        }
        let bucket = budget::PUBLIC_BUCKET.to_owned();
        let instance = self.config.instance(&host).map_err(|error| {
            JobError::permanent(format!("`{host}` is not a usable instance: {error}"))
        })?;
        let api = HttpInstance::with_client(&instance, String::new(), self.config.client());
        let (me_id, did_lookup) = self
            .resolve_remote_id(
                &api,
                &host,
                &bucket,
                account_id,
                user,
                target.origin_id.as_deref(),
            )
            .await?;
        let me = LocalId(me_id);
        let interval = self.config.request_interval();

        if did_lookup {
            tokio::time::sleep(interval).await;
        }
        budget::acquire(&*self.budget, &host, &bucket).await?;

        let page = match api
            .following(&me, PageParams::first(self.config.page_size))
            .await
        {
            Ok(page) => page,
            Err(InstanceError::Unauthorized) => {
                return Err(JobError::permanent(
                    "the origin instance requires authentication for follow lists",
                ));
            }
            Err(InstanceError::RateLimited { retry_after_s }) => {
                let delay = Duration::from_secs(u64::from(retry_after_s.max(1)));
                budget::hold(&*self.budget, &host, delay).await;
                return Err(JobError::retry(delay, "the instance asked us to slow down"));
            }
            Err(error) => {
                return Err(JobError::retry(
                    BACKOFF,
                    format!("the follow list could not be read: {error}"),
                ));
            }
        };

        self.finish_crawl(&host, &api, &bucket, &me, account_id, page)
            .await
    }

    /// Stores one page's accounts and returns the subject's local follow targets.
    async fn finish_crawl(
        &self,
        host: &str,
        api: &HttpInstance,
        bucket: &str,
        me: &LocalId,
        account_id: i64,
        page: Page<nodus_client_core::model::Account>,
    ) -> Result<Vec<i64>, JobError> {
        let interval = self.config.request_interval();
        tokio::time::sleep(interval).await;
        let followers = if matches!(self.budget.acquire(host, bucket).await, Ok(true)) {
            match api
                .account_followers(me, PageParams::first(self.config.page_size))
                .await
            {
                Ok(page) => Some(page),
                Err(error) => {
                    budget::hold_if_rate_limited(&*self.budget, host, &error).await;
                    None
                }
            }
        } else {
            None
        };
        let batch: Vec<NewAccount> = page
            .items
            .iter()
            .filter_map(|account| to_new_account(host, account))
            .collect();

        users::ensure_instance(&self.pool, host)
            .await
            .map_err(|error| database(&error))?;
        accounts::upsert_many(&self.pool, &batch)
            .await
            .map_err(|error| database(&error))?;

        if let Some(followers) = followers {
            let newcomers: Vec<NewAccount> = followers
                .items
                .iter()
                .filter_map(|account| to_new_account(host, account))
                .collect();
            accounts::upsert_many(&self.pool, &newcomers)
                .await
                .map_err(|error| database(&error))?;
        }

        let remote_ids: Vec<String> = batch
            .iter()
            .map(|account| account.remote_id.clone())
            .collect();
        let resolved = accounts::resolve_ids(&self.pool, host, &remote_ids)
            .await
            .map_err(|error| database(&error))?;

        Ok(resolved
            .into_iter()
            .map(|(local, _)| local)
            .filter(|local| *local != account_id)
            .collect())
    }
}

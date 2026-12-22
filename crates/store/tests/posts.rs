//! Integration tests for the post feed: candidates, snapshot write, cursor read.
//! They run against real Postgres because each rule is a predicate of one query.

use nodus_core::post::POST_MAX_AGE_DAYS;
use nodus_store::accounts;
use nodus_store::feed::posts::{self, NewPostItem};
use nodus_store::users;
use sqlx::PgPool;
use time::Duration;
use uuid::Uuid;

const HOME: &str = "home.test";
const REMOTE: &str = "remote.test";
const ORIGIN: &str = "origin.test";

/// Inserts (or finds) a local account row and returns its id.
async fn account(pool: &PgPool, host: &str, remote_id: i64, acct: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "INSERT INTO account (instance_host, remote_id, acct) VALUES ($1, $2, $3) \
         ON CONFLICT (instance_host, remote_id) DO UPDATE SET acct = EXCLUDED.acct RETURNING id",
    )
    .bind(host)
    .bind(remote_id)
    .bind(acct)
    .fetch_one(pool)
    .await
    .expect("upsert the account row")
}

/// One signed-in user with their local account row, plus both instances.
async fn seed_me(pool: &PgPool) -> (Uuid, i64) {
    users::ensure_instance(pool, HOME).await.expect("home");
    users::ensure_instance(pool, REMOTE).await.expect("remote");
    let user = users::upsert(pool, HOME, "1", "me").await.expect("user");
    let me = account(pool, HOME, 1, "me").await;
    (user.id, me)
}

/// A remote author with an affinity row for `user_id`; `expired` backdates it.
async fn candidate_author(
    pool: &PgPool,
    user_id: Uuid,
    remote_id: i64,
    acct: &str,
    weight: f32,
    expired: bool,
) -> i64 {
    let id = account(pool, REMOTE, remote_id, acct).await;
    sqlx::query(
        "INSERT INTO account_affinity (user_id, account_id, affinity, expires_at) \
         VALUES ($1, $2, $3, \
             now() + CASE WHEN $4 THEN interval '-1 hour' ELSE interval '1 day' END)",
    )
    .bind(user_id)
    .bind(id)
    .bind(weight)
    .bind(expired)
    .execute(pool)
    .await
    .expect("insert the account_affinity row");
    id
}

/// Inserts one status and returns its local id.
async fn post(
    pool: &PgPool,
    remote_id: i64,
    account_id: i64,
    visibility: &str,
    age: Duration,
) -> i64 {
    post_on(pool, REMOTE, remote_id, account_id, visibility, age).await
}

/// Inserts one status on an explicit instance and returns its local id.
async fn post_on(
    pool: &PgPool,
    host: &str,
    remote_id: i64,
    account_id: i64,
    visibility: &str,
    age: Duration,
) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "INSERT INTO status (instance_host, remote_id, account_id, content, visibility, created_at) \
         VALUES ($1, $2, $3, 'post ' || $2, $4, now() - ($5 * interval '1 second')) RETURNING id",
    )
    .bind(host)
    .bind(remote_id)
    .bind(account_id)
    .bind(visibility)
    .bind(age.whole_seconds())
    .fetch_one(pool)
    .await
    .expect("insert the status")
}

/// Records a rejection (`dismiss` or `not_interested`) of an author; the event points
/// at an `account` item because `recommendation_item_target_matches_kind` forbids a
/// `post` item from carrying an `account_id`.
async fn reject_author(pool: &PgPool, user_id: Uuid, account_id: i64, kind: &str, key: u8) {
    sqlx::query(
        "WITH new_item AS ( \
             INSERT INTO recommendation_item (user_id, account_id, kind, score, model_version) \
             VALUES ($1, $2, 'account', 0.5, 0) RETURNING id \
         ) \
         INSERT INTO interaction_event (user_id, item_id, kind, client_ts, idempotency_key) \
         SELECT $1, id, $3, now(), $4 FROM new_item",
    )
    .bind(user_id)
    .bind(account_id)
    .bind(kind)
    .bind(vec![key; 32])
    .execute(pool)
    .await
    .expect("record the rejection of an author");
}

/// Records a rejection (`dismiss` or `not_interested`) of one post; because
/// `recommendation_item_target_matches_kind` requires a `post` item to carry only
/// `status_id`, this is the path the old author-only filter could never match.
async fn reject_post(pool: &PgPool, user_id: Uuid, status_id: i64, kind: &str, key: u8) {
    sqlx::query(
        "WITH new_item AS ( \
             INSERT INTO recommendation_item (user_id, status_id, kind, score, model_version) \
             VALUES ($1, $2, 'post', 0.5, 0) RETURNING id \
         ) \
         INSERT INTO interaction_event (user_id, item_id, kind, client_ts, idempotency_key) \
         SELECT $1, id, $3, now(), $4 FROM new_item",
    )
    .bind(user_id)
    .bind(status_id)
    .bind(kind)
    .bind(vec![key; 32])
    .execute(pool)
    .await
    .expect("record the rejection of a post");
}

/// Status ids returned by each of the seven post candidate queries, in query order.
async fn every_pool_status_ids(pool: &PgPool, user_id: Uuid) -> Vec<(&'static str, Vec<i64>)> {
    fn ids(rows: Vec<nodus_store::feed::posts::PostCandidate>) -> Vec<i64> {
        rows.into_iter().map(|row| row.status_id).collect()
    }

    vec![
        (
            "candidates",
            ids(posts::candidates(pool, user_id, 10)
                .await
                .expect("read candidates")),
        ),
        (
            "fallback_candidates",
            ids(posts::fallback_candidates(pool, user_id, 10)
                .await
                .expect("read fallback candidates")),
        ),
        (
            "fresh_affinity_candidates",
            ids(posts::fresh_affinity_candidates(pool, user_id, 10)
                .await
                .expect("read fresh affinity candidates")),
        ),
        (
            "recent_candidates",
            ids(posts::recent_candidates(pool, user_id, 10)
                .await
                .expect("read recent candidates")),
        ),
        (
            "exploration_candidates",
            ids(posts::exploration_candidates(pool, user_id, 10)
                .await
                .expect("read exploration candidates")),
        ),
        (
            "trending_candidates",
            ids(posts::trending_candidates(pool, user_id, 10)
                .await
                .expect("read trending candidates")),
        ),
        (
            "personal_candidates",
            ids(posts::personal_candidates(pool, user_id, 10)
                .await
                .expect("read personal candidates")),
        ),
    ]
}

/// Builds one target post that every candidate query would return, then returns its
/// status and author ids. `me` follows two peers who both follow the target author,
/// so the target is reachable through the affinity, public, trending, cold-start,
/// exploration and personal rungs alike.
async fn seed_post_returned_by_every_pool(pool: &PgPool) -> (Uuid, i64, i64) {
    let (user_id, me) = seed_me(pool).await;
    let peer_one = account(pool, REMOTE, 10, "peer1").await;
    let peer_two = account(pool, REMOTE, 11, "peer2").await;
    let author = candidate_author(pool, user_id, 12, "author", 0.8, false).await;
    accounts::replace_follows(pool, me, &[peer_one, peer_two], "server_sync")
        .await
        .expect("me follows both peers");
    accounts::replace_follows(pool, peer_one, &[author], "expansion")
        .await
        .expect("peer one follows the author");
    accounts::replace_follows(pool, peer_two, &[author], "expansion")
        .await
        .expect("peer two follows the author");
    let target = post(pool, 800, author, "public", Duration::hours(1)).await;
    sqlx::query("UPDATE status SET favourites_count = 10, reblogs_count = 2 WHERE id = $1")
        .bind(target)
        .execute(pool)
        .await
        .expect("give the target enough engagement to trend");
    (user_id, target, author)
}

/// Every candidate query returns exactly `expected` for the seeded target.
async fn assert_every_pool_returns(pool: &PgPool, user_id: Uuid, expected: &[i64]) {
    for (name, ids) in every_pool_status_ids(pool, user_id).await {
        assert_eq!(
            ids.as_slice(),
            expected,
            "{name} returned unexpected candidates: {ids:?}"
        );
    }
}

fn item(status_id: i64, score: f64) -> NewPostItem {
    NewPostItem {
        status_id,
        score,
        reason: serde_json::json!({"code": "affinity"}),
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn old_and_followed_authors_are_not_post_candidates(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let alice = candidate_author(&pool, user_id, 10, "alice", 0.5, false).await;
    let bob = candidate_author(&pool, user_id, 11, "bob", 0.9, false).await;
    let carol = candidate_author(&pool, user_id, 12, "carol", 0.95, false).await;

    let fresh = post(&pool, 100, alice, "public", Duration::days(1)).await;
    let old = Duration::days(i64::from(POST_MAX_AGE_DAYS) + 3);
    post(&pool, 101, bob, "public", old).await;
    post(&pool, 102, carol, "public", Duration::days(1)).await;
    accounts::replace_follows(&pool, me, &[carol], "server_sync")
        .await
        .expect("record the follow edge");

    // bob's post is ten days old and carol is followed, yet both outrank alice.
    let candidates = posts::candidates(&pool, user_id, 10)
        .await
        .expect("read the post candidates");
    let ids: Vec<i64> = candidates.iter().map(|row| row.status_id).collect();
    assert_eq!(ids, vec![fresh], "unexpected candidates: {ids:?}");
    assert_eq!(candidates[0].account_acct, "alice");
    assert_eq!(candidates[0].content, "post 100");
    assert!((candidates[0].affinity - 0.5).abs() < 1e-6);
    assert!(
        posts::candidates(&pool, user_id, 0)
            .await
            .expect("read an empty candidate pool")
            .is_empty()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn unlisted_posts_are_candidates(pool: PgPool) {
    let (user_id, _) = seed_me(&pool).await;
    let alice = candidate_author(&pool, user_id, 10, "alice", 0.7, false).await;

    // `status_visibility_retained` admits only 'public' and 'unlisted', so the
    // private case is unrepresentable: this asserts the half the schema can hold.
    let id = post(&pool, 200, alice, "unlisted", Duration::days(2)).await;

    let candidates = posts::candidates(&pool, user_id, 10)
        .await
        .expect("read the post candidates");
    assert_eq!(candidates[0].status_id, id);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_dismissed_author_and_an_expired_affinity_contribute_nothing(pool: PgPool) {
    let (user_id, _) = seed_me(&pool).await;
    let alice = candidate_author(&pool, user_id, 10, "alice", 0.99, false).await;
    let bob = candidate_author(&pool, user_id, 11, "bob", 0.98, true).await;
    let carol = candidate_author(&pool, user_id, 12, "carol", 0.4, false).await;

    post(&pool, 300, alice, "public", Duration::hours(1)).await;
    post(&pool, 301, bob, "public", Duration::hours(1)).await;
    let carol_post = post(&pool, 302, carol, "public", Duration::hours(1)).await;
    reject_author(&pool, user_id, alice, "dismiss", 3).await;

    // alice is the strongest match but dismissed; bob's affinity has expired.
    let candidates = posts::candidates(&pool, user_id, 10)
        .await
        .expect("read the post candidates");
    let ids: Vec<i64> = candidates.iter().map(|row| row.status_id).collect();
    assert_eq!(ids, vec![carol_post], "unexpected candidates: {ids:?}");
    assert_eq!(candidates[0].account_acct, "carol");
}

#[sqlx::test(migrations = "./migrations")]
async fn persist_keeps_input_order_and_page_continues_by_item_id(pool: PgPool) {
    let (user_id, _) = seed_me(&pool).await;
    let alice = candidate_author(&pool, user_id, 10, "alice", 0.8, false).await;
    let bob = candidate_author(&pool, user_id, 11, "bob", 0.6, false).await;
    let first_post = post(&pool, 400, alice, "public", Duration::hours(1)).await;
    let second_post = post(&pool, 401, alice, "public", Duration::hours(2)).await;
    let bob_post = post(&pool, 402, bob, "public", Duration::hours(3)).await;

    let items = [
        item(first_post, 0.9),
        item(second_post, 0.8),
        item(bob_post, 0.7),
    ];
    let feed_id = Uuid::now_v7();
    let written = posts::persist(&pool, user_id, feed_id, 0, &items)
        .await
        .expect("persist the post snapshot");
    let zipped: Vec<i64> = written.iter().map(|(_, status_id)| *status_id).collect();
    let expected: Vec<i64> = items.iter().map(|row| row.status_id).collect();
    assert_eq!(zipped, expected, "rows keep the input order");
    assert!(written.windows(2).all(|p| p[0].0 < p[1].0), "{written:?}");

    let first = posts::page(&pool, user_id, feed_id, 0, 2)
        .await
        .expect("read the first page");
    let first_ids: Vec<i64> = first.iter().map(|row| row.id).collect();
    assert_eq!(first_ids, vec![written[0].0, written[1].0]);
    assert_eq!(first[0].reason["code"], "affinity");
    assert!((first[0].score - 0.9_f32).abs() < 1e-6);

    let rest = posts::page(&pool, user_id, feed_id, first[1].id, 10)
        .await
        .expect("read the next page");
    let rest_ids: Vec<i64> = rest.iter().map(|row| row.id).collect();
    assert_eq!(rest_ids, vec![written[2].0], "no repeat past the cursor");
    assert_eq!(rest[0].content, "post 402");
    assert!(
        posts::page(&pool, user_id, feed_id, written[2].0, 10)
            .await
            .expect("read past the end of the snapshot")
            .is_empty()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_snapshot_belongs_to_one_user(pool: PgPool) {
    let (user_id, _) = seed_me(&pool).await;
    let alice = candidate_author(&pool, user_id, 10, "alice", 0.8, false).await;
    let post_id = post(&pool, 500, alice, "public", Duration::hours(1)).await;

    let feed_id = Uuid::now_v7();
    posts::persist(&pool, user_id, feed_id, 0, &[item(post_id, 0.6)])
        .await
        .expect("persist the post snapshot");
    let mine = posts::page(&pool, user_id, feed_id, 0, 10)
        .await
        .expect("read the owner's page");
    assert_eq!(mine.len(), 1, "the snapshot is readable by its owner");

    let other = users::upsert(&pool, HOME, "2", "other").await.expect("u2");
    assert!(
        posts::page(&pool, other.id, feed_id, 0, 10)
            .await
            .expect("read the second user's page")
            .is_empty(),
        "a feed id from another user's snapshot yields nothing"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn followed_posts_fill_an_empty_affinity_pool(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let carol = candidate_author(&pool, user_id, 12, "carol", 0.9, false).await;
    let followed = post(&pool, 500, carol, "public", Duration::hours(1)).await;
    accounts::replace_follows(&pool, me, &[carol], "server_sync")
        .await
        .expect("record the follow edge");

    assert!(
        posts::candidates(&pool, user_id, 10)
            .await
            .expect("read the personal pool")
            .is_empty(),
        "a followed author is not a personal candidate"
    );
    let fallback = posts::fallback_candidates(&pool, user_id, 10)
        .await
        .expect("read the cold-start pool");
    let ids: Vec<i64> = fallback.iter().map(|row| row.status_id).collect();
    assert_eq!(ids, vec![followed]);
    assert!((fallback[0].affinity - 0.5).abs() < f64::EPSILON);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_user_without_an_account_row_still_gets_a_post_feed(pool: PgPool) {
    users::ensure_instance(&pool, HOME).await.expect("home");
    users::ensure_instance(&pool, REMOTE).await.expect("remote");
    let user = users::upsert(&pool, HOME, "1", "newcomer")
        .await
        .expect("user");
    let account_row = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM account WHERE instance_host = $1 AND remote_id = $2",
    )
    .bind(HOME)
    .bind("1")
    .fetch_optional(&pool)
    .await
    .expect("look up the account row");
    assert!(
        account_row.is_none(),
        "the user must not have an account row"
    );

    let alice = account(&pool, REMOTE, 70, "alice").await;
    let fresh = post(&pool, 700, alice, "public", Duration::hours(1)).await;
    sqlx::query("UPDATE status SET favourites_count = 10, reblogs_count = 2 WHERE id = $1")
        .bind(fresh)
        .execute(&pool)
        .await
        .expect("give the post some engagement");

    let fallback = posts::fallback_candidates(&pool, user.id, 10)
        .await
        .expect("cold-start pool for a user without an account row");
    let fallback_ids: Vec<i64> = fallback.iter().map(|row| row.status_id).collect();
    assert_eq!(fallback_ids, vec![fresh]);

    let recent = posts::recent_candidates(&pool, user.id, 10)
        .await
        .expect("recent pool for a user without an account row");
    let recent_ids: Vec<i64> = recent.iter().map(|row| row.status_id).collect();
    assert_eq!(recent_ids, vec![fresh]);

    let trending = posts::trending_candidates(&pool, user.id, 10)
        .await
        .expect("trending pool for a user without an account row");
    let trending_ids: Vec<i64> = trending.iter().map(|row| row.status_id).collect();
    assert_eq!(trending_ids, vec![fresh]);
}

#[sqlx::test(migrations = "./migrations")]
async fn exploration_walks_past_the_people_the_user_follows(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let alice = account(&pool, REMOTE, 20, "alice").await;
    let dave = account(&pool, REMOTE, 21, "dave").await;
    accounts::replace_follows(&pool, me, &[alice], "server_sync")
        .await
        .expect("me follows alice");
    accounts::replace_follows(&pool, alice, &[dave], "expansion")
        .await
        .expect("alice follows dave");
    let fresh = post(&pool, 200, dave, "public", Duration::hours(2)).await;

    let rows = posts::exploration_candidates(&pool, user_id, 10)
        .await
        .expect("walk two hops out");
    let ids: Vec<i64> = rows.iter().map(|row| row.status_id).collect();
    assert_eq!(ids, vec![fresh], "unexpected exploration: {ids:?}");
    assert!((rows[0].affinity - 0.34).abs() < 1e-6);
}

#[sqlx::test(migrations = "./migrations")]
async fn trending_prefers_attention_per_hour(pool: PgPool) {
    let (user_id, _me) = seed_me(&pool).await;
    let alice = account(&pool, REMOTE, 30, "alice").await;
    let bob = account(&pool, REMOTE, 31, "bob").await;
    let old_but_loved = post(&pool, 300, alice, "public", Duration::days(2)).await;
    let fresh = post(&pool, 301, bob, "public", Duration::hours(1)).await;
    for (id, favourites, reblogs) in [(old_but_loved, 200, 50), (fresh, 50, 20)] {
        sqlx::query("UPDATE status SET favourites_count = $2, reblogs_count = $3 WHERE id = $1")
            .bind(id)
            .bind(favourites)
            .bind(reblogs)
            .execute(&pool)
            .await
            .expect("set engagement");
    }

    let rows = posts::trending_candidates(&pool, user_id, 10)
        .await
        .expect("read trending");
    let ids: Vec<i64> = rows.iter().map(|row| row.status_id).collect();
    assert_eq!(ids.first(), Some(&fresh), "unexpected trending: {ids:?}");
}

#[sqlx::test(migrations = "./migrations")]
async fn hidden_accounts_stay_out_of_every_pool(pool: PgPool) {
    let (user_id, _me) = seed_me(&pool).await;
    let hidden = account(&pool, REMOTE, 40, "hidden").await;
    sqlx::query("UPDATE account SET discoverable = false WHERE id = $1")
        .bind(hidden)
        .execute(&pool)
        .await
        .expect("hide the account");
    post(&pool, 400, hidden, "public", Duration::hours(1)).await;

    assert!(
        posts::trending_candidates(&pool, user_id, 10)
            .await
            .expect("trending")
            .is_empty()
    );
    assert!(
        posts::fallback_candidates(&pool, user_id, 10)
            .await
            .expect("fallback")
            .is_empty()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn personal_candidates_decodes_shared_and_acted_authors(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let peer_one = account(&pool, REMOTE, 50, "peer1").await;
    let peer_two = account(&pool, REMOTE, 51, "peer2").await;
    let shared_author = account(&pool, REMOTE, 52, "shared").await;
    let acted_author = account(&pool, REMOTE, 53, "acted").await;

    sqlx::query(
        "UPDATE account \
         SET remote_id = 'origin-52', display_name = 'Shared Author', \
             avatar_url = 'https://remote.test/avatar.png', followers_count = 420 \
         WHERE id = $1",
    )
    .bind(shared_author)
    .execute(&pool)
    .await
    .expect("enrich shared_author");

    // `me` follows two peers who both follow `shared_author`.
    accounts::replace_follows(&pool, me, &[peer_one, peer_two], "server_sync")
        .await
        .expect("me follows peers");
    accounts::replace_follows(&pool, peer_one, &[shared_author], "expansion")
        .await
        .expect("peer_one follows shared_author");
    accounts::replace_follows(&pool, peer_two, &[shared_author], "expansion")
        .await
        .expect("peer_two follows shared_author");

    // Three posts from shared_author (position <= 2 keeps the two newest).
    let shared_oldest = post(&pool, 600, shared_author, "public", Duration::hours(5)).await;
    let shared_mid = post(&pool, 601, shared_author, "public", Duration::hours(3)).await;
    let shared_newest = post(&pool, 602, shared_author, "unlisted", Duration::hours(1)).await;
    sqlx::query(
        "UPDATE status \
         SET remote_id = 'note-602', in_reply_to_id = 999, url = 'https://remote.test/@shared/602', \
             favourites_count = 7, reblogs_count = 3, replies_count = 2, sensitive = true, \
             spoiler_text = 'cw' \
         WHERE id = $1",
    )
    .bind(shared_newest)
    .execute(&pool)
    .await
    .expect("enrich shared_newest");

    // User boosted a post by `acted_author` (keep nullable account fields NULL).
    let acted_post = post(&pool, 610, acted_author, "public", Duration::hours(2)).await;
    sqlx::query(
        "WITH new_item AS ( \
             INSERT INTO recommendation_item (user_id, status_id, kind, score, model_version) \
             VALUES ($1, $2, 'post', 0.5, 0) RETURNING id \
         ) \
         INSERT INTO interaction_event (user_id, item_id, kind, client_ts, idempotency_key) \
         SELECT $1, id, 'boost', now(), $3 FROM new_item",
    )
    .bind(user_id)
    .bind(acted_post)
    .bind(vec![7_u8; 32])
    .execute(&pool)
    .await
    .expect("record boost event");

    let rows = posts::personal_candidates(&pool, user_id, 10)
        .await
        .expect("decode personal_candidates rows");

    let ids: Vec<i64> = rows.iter().map(|row| row.status_id).collect();
    // `acted_author` has affinity 0.55 > `shared_author` 0.41; `shared_oldest` is dropped by position <= 2.
    assert_eq!(ids, vec![acted_post, shared_newest, shared_mid]);
    assert!(!ids.contains(&shared_oldest));

    let acted_row = &rows[0];
    assert!((acted_row.affinity - 0.55).abs() < 1e-6);
    assert_eq!(acted_row.account_id, acted_author);
    assert_eq!(acted_row.account_acct, "acted");
    assert_eq!(acted_row.account_display_name, None);
    assert_eq!(acted_row.account_avatar_url, None);
    assert_eq!(acted_row.account_followers_count, 0);
    assert_eq!(acted_row.account_instance_host, REMOTE);
    assert_eq!(acted_row.account_remote_id, "53");
    assert_eq!(acted_row.instance_host, REMOTE);
    assert_eq!(acted_row.status_remote_id, "610");
    assert!(!acted_row.is_reply);

    let shared_row = &rows[1];
    assert!((shared_row.affinity - 0.41).abs() < 1e-6);
    assert_eq!(shared_row.status_remote_id, "note-602");
    assert_eq!(shared_row.account_id, shared_author);
    assert_eq!(shared_row.account_remote_id, "origin-52");
    assert_eq!(shared_row.content, "post 602");
    assert_eq!(shared_row.favourites_count, 7);
    assert_eq!(shared_row.reblogs_count, 3);
    assert_eq!(shared_row.replies_count, 2);
    assert!(shared_row.is_reply);
    assert_eq!(shared_row.account_acct, "shared");
    assert_eq!(
        shared_row.account_display_name.as_deref(),
        Some("Shared Author")
    );
    assert_eq!(
        shared_row.account_avatar_url.as_deref(),
        Some("https://remote.test/avatar.png")
    );
    assert_eq!(shared_row.account_followers_count, 420);
    assert_eq!(shared_row.account_instance_host, REMOTE);
    assert_eq!(shared_row.account_remote_id, "origin-52");
    assert_eq!(shared_row.instance_host, REMOTE);
    assert_eq!(
        shared_row.url.as_deref(),
        Some("https://remote.test/@shared/602")
    );
    assert_eq!(shared_row.media, serde_json::json!([]));
    assert!(shared_row.sensitive);
    assert_eq!(shared_row.spoiler_text, "cw");
    assert_eq!(shared_row.emojis, serde_json::json!([]));
}

/// An origin-fetched status lives on the author's host while the account row keeps
/// the observing instance's host and shadow id. Every candidate query and the
/// snapshot read must report the status host with the author's origin id, never the
/// observing pair, or the client routes to the wrong server.
#[sqlx::test(migrations = "./migrations")]
async fn origin_fetched_posts_report_status_host_and_origin_id(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    users::ensure_instance(&pool, ORIGIN)
        .await
        .expect("origin instance");
    let alice = candidate_author(&pool, user_id, 10, "alice@origin.test", 0.8, false).await;
    let peer_one = account(&pool, REMOTE, 11, "peer1").await;
    let peer_two = account(&pool, REMOTE, 12, "peer2").await;
    sqlx::query(
        "UPDATE account SET remote_id = 'shadow-10', origin_id = 'origin-10' WHERE id = $1",
    )
    .bind(alice)
    .execute(&pool)
    .await
    .expect("enrich the observing account row");

    let status_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO status (instance_host, remote_id, account_id, content, visibility, \
             favourites_count, reblogs_count, created_at) \
         VALUES ($1, 'origin-status-1', $2, 'origin fetched', 'public', 5, 2, \
             now() - interval '1 hour') RETURNING id",
    )
    .bind(ORIGIN)
    .bind(alice)
    .fetch_one(&pool)
    .await
    .expect("insert an origin-fetched status");

    // `exploration_candidates` and `personal_candidates` reach alice through the
    // two peers the reader follows.
    accounts::replace_follows(&pool, me, &[peer_one, peer_two], "server_sync")
        .await
        .expect("me follows the peers");
    accounts::replace_follows(&pool, peer_one, &[alice], "expansion")
        .await
        .expect("peer_one follows alice");
    accounts::replace_follows(&pool, peer_two, &[alice], "expansion")
        .await
        .expect("peer_two follows alice");

    let check = |label: &str, rows: &[posts::PostCandidate]| {
        assert_eq!(rows.len(), 1, "{label}: {rows:?}");
        let row = &rows[0];
        assert_eq!(row.status_id, status_id, "{label}");
        assert_eq!(row.status_remote_id, "origin-status-1", "{label}");
        assert_eq!(row.instance_host, ORIGIN, "{label}");
        assert_eq!(row.account_instance_host, REMOTE, "{label}");
        assert_eq!(row.account_remote_id, "origin-10", "{label}");
    };

    check(
        "candidates",
        &posts::candidates(&pool, user_id, 10)
            .await
            .expect("read candidates"),
    );
    check(
        "fallback",
        &posts::fallback_candidates(&pool, user_id, 10)
            .await
            .expect("read fallback candidates"),
    );
    check(
        "fresh affinity",
        &posts::fresh_affinity_candidates(&pool, user_id, 10)
            .await
            .expect("read fresh affinity candidates"),
    );
    check(
        "recent",
        &posts::recent_candidates(&pool, user_id, 10)
            .await
            .expect("read recent candidates"),
    );
    check(
        "exploration",
        &posts::exploration_candidates(&pool, user_id, 10)
            .await
            .expect("read exploration candidates"),
    );
    check(
        "trending",
        &posts::trending_candidates(&pool, user_id, 10)
            .await
            .expect("read trending candidates"),
    );
    check(
        "personal",
        &posts::personal_candidates(&pool, user_id, 10)
            .await
            .expect("read personal candidates"),
    );

    let feed_id = Uuid::now_v7();
    posts::persist(&pool, user_id, feed_id, 0, &[item(status_id, 0.7)])
        .await
        .expect("persist the origin-fetched post");
    let snapshot = posts::page(&pool, user_id, feed_id, 0, 10)
        .await
        .expect("read the snapshot page");
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].status_id, status_id);
    assert_eq!(snapshot[0].status_remote_id, "origin-status-1");
    assert_eq!(snapshot[0].instance_host, ORIGIN);
    assert_eq!(snapshot[0].account_instance_host, REMOTE);
    assert_eq!(snapshot[0].account_remote_id, "origin-10");

    // An origin-fetched author whose origin id has not been learned yet must decode
    // as an empty id rather than the observing instance's shadow id.
    sqlx::query("UPDATE account SET origin_id = NULL WHERE id = $1")
        .bind(alice)
        .execute(&pool)
        .await
        .expect("clear the learned origin id");
    let unknown_origin = posts::fallback_candidates(&pool, user_id, 10)
        .await
        .expect("read fallback candidates without an origin id");
    assert_eq!(unknown_origin[0].instance_host, ORIGIN);
    assert_eq!(unknown_origin[0].account_remote_id, "");
    let snapshot = posts::page(&pool, user_id, feed_id, 0, 10)
        .await
        .expect("read the snapshot page without an origin id");
    assert_eq!(snapshot[0].account_remote_id, "");
}

#[sqlx::test(migrations = "./migrations")]
async fn a_post_item_dismiss_excludes_the_post_from_every_pool(pool: PgPool) {
    let (user_id, target, _) = seed_post_returned_by_every_pool(&pool).await;
    assert_every_pool_returns(&pool, user_id, &[target]).await;

    reject_post(&pool, user_id, target, "dismiss", 10).await;
    assert_every_pool_returns(&pool, user_id, &[]).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn a_post_item_not_interested_excludes_the_post_from_every_pool(pool: PgPool) {
    let (user_id, target, _) = seed_post_returned_by_every_pool(&pool).await;
    assert_every_pool_returns(&pool, user_id, &[target]).await;

    reject_post(&pool, user_id, target, "not_interested", 11).await;
    assert_every_pool_returns(&pool, user_id, &[]).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn an_account_item_dismiss_excludes_the_author_from_every_pool(pool: PgPool) {
    let (user_id, target, author) = seed_post_returned_by_every_pool(&pool).await;
    assert_every_pool_returns(&pool, user_id, &[target]).await;

    reject_author(&pool, user_id, author, "dismiss", 12).await;
    assert_every_pool_returns(&pool, user_id, &[]).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn an_account_item_not_interested_excludes_the_author_from_every_pool(pool: PgPool) {
    let (user_id, target, author) = seed_post_returned_by_every_pool(&pool).await;
    assert_every_pool_returns(&pool, user_id, &[target]).await;

    reject_author(&pool, user_id, author, "not_interested", 13).await;
    assert_every_pool_returns(&pool, user_id, &[]).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn personal_candidates_honour_author_rejections_and_drop_self_and_followed(pool: PgPool) {
    let (user_id, me) = seed_me(&pool).await;
    let peer_one = account(&pool, REMOTE, 20, "peer1").await;
    let peer_two = account(&pool, REMOTE, 21, "peer2").await;
    let dismissed = account(&pool, REMOTE, 22, "dismissed").await;
    let not_interested = account(&pool, REMOTE, 23, "not_interested").await;
    let followed = account(&pool, REMOTE, 24, "followed").await;

    accounts::replace_follows(&pool, me, &[peer_one, peer_two, followed], "server_sync")
        .await
        .expect("me follows the peers and the already-followed author");
    accounts::replace_follows(&pool, peer_one, &[dismissed, not_interested], "expansion")
        .await
        .expect("peer one follows both shared authors");
    accounts::replace_follows(&pool, peer_two, &[dismissed, not_interested], "expansion")
        .await
        .expect("peer two follows both shared authors");

    let dismissed_post = post(&pool, 900, dismissed, "public", Duration::hours(2)).await;
    let not_interested_post = post(&pool, 901, not_interested, "public", Duration::hours(2)).await;
    let followed_post = post(&pool, 902, followed, "public", Duration::hours(2)).await;
    let own_post = post_on(&pool, HOME, 903, me, "public", Duration::hours(2)).await;

    // `shared` is the only rung with rows so far: the two peers both follow the
    // rejected authors.
    let baseline = posts::personal_candidates(&pool, user_id, 10)
        .await
        .expect("read the personal candidates before feedback");
    let mut baseline_ids: Vec<i64> = baseline.iter().map(|row| row.status_id).collect();
    baseline_ids.sort_unstable();
    let mut expected = vec![dismissed_post, not_interested_post];
    expected.sort_unstable();
    assert_eq!(
        baseline_ids, expected,
        "the shared rung should surface both authors before feedback"
    );

    // Author-level rejections do not carry `status_id`, and the boost/click events
    // pull the followed author and the reader into `acted`.
    reject_author(&pool, user_id, dismissed, "dismiss", 20).await;
    reject_author(&pool, user_id, not_interested, "not_interested", 21).await;
    sqlx::query(
        "WITH new_item AS ( \
             INSERT INTO recommendation_item (user_id, status_id, kind, score, model_version) \
             VALUES ($1, $2, 'post', 0.5, 0) RETURNING id \
         ) \
         INSERT INTO interaction_event (user_id, item_id, kind, client_ts, idempotency_key) \
         SELECT $1, id, 'boost', now(), $3 FROM new_item",
    )
    .bind(user_id)
    .bind(followed_post)
    .bind(vec![22_u8; 32])
    .execute(&pool)
    .await
    .expect("record a boost of the followed author's post");
    sqlx::query(
        "WITH new_item AS ( \
             INSERT INTO recommendation_item (user_id, account_id, kind, score, model_version) \
             VALUES ($1, $2, 'account', 0.5, 0) RETURNING id \
         ) \
         INSERT INTO interaction_event (user_id, item_id, kind, client_ts, idempotency_key) \
         SELECT $1, id, 'click', now(), $3 FROM new_item",
    )
    .bind(user_id)
    .bind(me)
    .bind(vec![23_u8; 32])
    .execute(&pool)
    .await
    .expect("record a click on the reader's own account item");

    let rows = posts::personal_candidates(&pool, user_id, 10)
        .await
        .expect("read the personal candidates after feedback");
    let ids: Vec<i64> = rows.iter().map(|row| row.status_id).collect();
    assert!(
        ids.is_empty(),
        "rejected, followed and self authors must not be personal candidates; \
         own post {own_post}, followed post {followed_post}, got {ids:?}"
    );
}

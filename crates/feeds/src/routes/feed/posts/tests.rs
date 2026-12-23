//! Unit tests for the parts of the post feed that do not need a database.
//!
//! The ranking itself lives in `nodus-core` and is tested there; what is tested here
//! is the arithmetic this file owns: the age clamp, the attention scale, and the
//! rule that an unusable input cannot become a top row.

use super::{account_path, engagement_prior, hours_between, rank, rfc3339};
use nodus_store::feed::posts::PostCandidate;
use time::{Duration, OffsetDateTime};

fn candidate(
    status_id: i64,
    account_id: i64,
    affinity: f64,
    published_at: OffsetDateTime,
) -> PostCandidate {
    PostCandidate {
        status_id,
        status_remote_id: format!("remote-{status_id}"),
        account_id,
        account_remote_id: format!("account-remote-{account_id}"),
        affinity,
        content: format!("post {status_id}"),
        favourites_count: 0,
        reblogs_count: 0,
        replies_count: 0,
        published_at,
        is_reply: false,
        account_acct: format!("author{account_id}"),
        account_display_name: None,
        account_avatar_url: None,
        account_followers_count: 10,
        account_instance_host: "home.test".to_owned(),
        instance_host: "home.test".to_owned(),
        url: None,
        media: serde_json::Value::Null,
        sensitive: false,
        spoiler_text: String::new(),
        emojis: serde_json::Value::Null,
    }
}

#[test]
fn a_post_from_the_future_is_not_younger_than_now() {
    let now = OffsetDateTime::now_utc();
    let future = now + Duration::hours(3);
    assert!((hours_between(now, future) - 0.0).abs() < f64::EPSILON);
}

#[test]
fn age_is_measured_in_hours() {
    let now = OffsetDateTime::now_utc();
    assert!((hours_between(now, now - Duration::minutes(90)) - 1.5).abs() < 1e-9);
}

#[test]
fn attention_grows_slowly_and_boosts_count_double() {
    let none = engagement_prior(0, 0);
    let hundred = engagement_prior(100, 0);
    let boosted = engagement_prior(0, 50);
    assert!(
        (none - 1.0).abs() < 1e-9,
        "no attention is the floor: {none}"
    );
    assert!(
        hundred > none && hundred < 3.0,
        "a hundred is about 2: {hundred}"
    );
    assert!(
        (boosted - hundred).abs() < 1e-9,
        "fifty boosts weigh as much as a hundred favourites: {boosted} vs {hundred}"
    );
}

#[test]
fn timestamps_are_rfc3339_with_z() {
    let stamp = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid");
    assert_eq!(rfc3339(stamp), "2023-11-14T22:13:20Z");
}

#[test]
fn a_cached_post_links_the_account_by_the_hosts_shadow_id() {
    assert_eq!(
        account_path("alice", "home.test", "home.test", "shadow-1"),
        "/accounts/home.test/shadow-1"
    );
}

#[test]
fn an_origin_fetched_post_links_the_origin_with_the_origin_id() {
    assert_eq!(
        account_path("alice@origin.test", "origin.test", "home.test", "origin-1"),
        "/accounts/origin.test/origin-1"
    );
}

#[test]
fn an_origin_fetched_post_without_an_origin_id_links_the_handle() {
    assert_eq!(
        account_path("alice@origin.test", "origin.test", "home.test", ""),
        "https://origin.test/@alice"
    );
}

#[test]
fn a_cold_start_backfill_post_from_sixty_days_ago_survives_ranking() {
    let now = OffsetDateTime::now_utc();
    let published_at = now - Duration::days(60);

    let (warm, _) = rank(
        vec![candidate(1, 10, 0.2, published_at)],
        now,
        10,
        false,
        &[],
    );
    let (cold, _) = rank(
        vec![candidate(1, 10, 0.2, published_at)],
        now,
        10,
        true,
        &[],
    );

    assert!(warm.is_empty(), "warm ranking drops the decayed post");
    assert_eq!(cold.len(), 1, "cold start keeps the backfill post");
    assert!(cold[0].0 > f64::from(f32::MIN_POSITIVE));
}

#[test]
fn per_author_cap_keeps_the_highest_scored_posts_deterministically() {
    let now = OffsetDateTime::now_utc();
    let published_at = now - Duration::hours(1);
    let forward = vec![
        candidate(1, 10, 0.9, published_at),
        candidate(2, 10, 0.8, published_at),
        candidate(3, 10, 0.7, published_at),
        candidate(4, 20, 0.5, published_at),
        candidate(5, 20, 0.4, published_at),
    ];
    let mut reverse = forward
        .iter()
        .map(|item| {
            candidate(
                item.status_id,
                item.account_id,
                item.affinity,
                item.published_at,
            )
        })
        .collect::<Vec<_>>();
    reverse.reverse();

    let (from_forward, _) = rank(forward, now, 4, false, &[]);
    let (from_reverse, _) = rank(reverse, now, 4, false, &[]);
    let forward_ids = from_forward
        .iter()
        .map(|(_, item)| item.status_id)
        .collect::<Vec<_>>();
    let reverse_ids = from_reverse
        .iter()
        .map(|(_, item)| item.status_id)
        .collect::<Vec<_>>();

    assert_eq!(forward_ids, vec![1, 2, 4, 5]);
    assert_eq!(reverse_ids, forward_ids);
}

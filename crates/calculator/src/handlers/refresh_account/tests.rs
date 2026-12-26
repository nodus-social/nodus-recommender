//! The pure half of `refresh_account`: visibility, counts and timestamp mapping.
//!
//! Nothing here touches the network or the database. The walk itself is a thin
//! loop over [`map_status`], so pinning the mapping pins the only rule that can
//! silently ingest a post we must not keep.

use nodus_client_core::model::{Account, PreferenceRefusal, Status, Visibility};

use nodus_client_core::Error as InstanceError;

use super::fetch::{classify, map_status, remote_acct};
use crate::handlers::JobError;

fn author() -> Account {
    Account {
        id: "1".to_owned(),
        acct: "alice".to_owned(),
        display_name: "Alice".to_owned(),
        note: String::new(),
        avatar: String::new(),
        header: String::new(),
        avatar_meta: None,
        header_meta: None,
        bot: false,
        locked: false,
        discoverable: None,
        indexable: None,
        noindex: None,
        followers_count: 0,
        following_count: 0,
        statuses_count: 0,
        last_status_at: None,
        moved_to: None,
        also_known_as: Vec::new(),
        fields: Vec::new(),
        emojis: Vec::new(),
        roles: Vec::new(),
    }
}

fn status(id: &str, visibility: Visibility) -> Status {
    Status {
        url: None,
        sensitive: false,
        spoiler_text: String::new(),
        media_attachments: Vec::new(),
        mentions: Vec::new(),
        tags: Vec::new(),
        poll: None,
        edited_at: None,
        pinned: None,
        id: id.to_owned(),
        created_at: "2026-11-06T21:00:00.000Z".to_owned(),
        content: "<p>hello</p>".to_owned(),
        content_format: None,
        content_source: None,
        visibility,
        account: author(),
        favourites_count: 3,
        reblogs_count: 2,
        replies_count: 1,
        favourited: false,
        reblogged: false,
        bookmarked: false,
        reblog: None,
        quote: None,
        in_reply_to_id: None,
        language: None,
        emojis: Vec::new(),
        card: None,
        reactions: Vec::new(),
        viewer_reaction: None,
    }
}

#[test]
fn a_private_or_direct_status_is_dropped() {
    for visibility in [Visibility::Private, Visibility::Direct] {
        assert!(
            map_status("example.social", 7, &status("110", visibility)).is_none(),
            "{visibility:?} must not be retained"
        );
    }
}

#[test]
fn a_public_status_keeps_its_counts_and_visibility() {
    let mapped = map_status("example.social", 7, &status("110", Visibility::Public))
        .expect("a public status maps");

    assert_eq!(mapped.instance_host, "example.social");
    assert_eq!(mapped.account_id, 7);
    assert_eq!(mapped.remote_id, "110");
    assert_eq!(mapped.visibility, "public");
    assert_eq!(mapped.favourites_count, 3);
    assert_eq!(mapped.reblogs_count, 2);
    assert_eq!(mapped.replies_count, 1);
    assert_eq!(mapped.language, None);
    assert_eq!(mapped.published_at.year(), 2026);
}

#[test]
fn an_unparseable_numeric_field_falls_back_instead_of_panicking() {
    let mut huge = status("110", Visibility::Unlisted);
    huge.favourites_count = u64::MAX;
    huge.reblogs_count = u64::MAX;
    huge.replies_count = u64::MAX;

    let mapped = map_status("example.social", 7, &huge).expect("a huge count still maps");
    assert_eq!(mapped.favourites_count, i32::MAX);
    assert_eq!(mapped.reblogs_count, i32::MAX);
    assert_eq!(mapped.replies_count, i32::MAX);
    assert_eq!(mapped.visibility, "unlisted");

    let unnamed = status("01M7GK5K46EA1TNQRY7N0N61YW", Visibility::Public);
    let mapped = map_status("example.social", 7, &unnamed).expect("a ULID status maps");
    assert_eq!(mapped.remote_id, "01M7GK5K46EA1TNQRY7N0N61YW");
}

#[test]
fn refresh_config_applies_budget_fraction_and_post_retention_days() {
    use std::sync::Arc;
    use std::time::Duration;

    use nodus_store::crypto::TokenSealer;

    let sealer = Arc::new(
        TokenSealer::from_base64("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=").expect("key"),
    );
    let config = super::RefreshConfig::new(sealer, 4.0)
        .with_budget_fraction(0.5)
        .with_post_retention_days(45);

    assert!((config.effective_rps() - 2.0).abs() < 1e-9);
    assert_eq!(config.budget_rate(), 2);
    assert_eq!(config.request_interval, Duration::from_millis(500));
    assert_eq!(config.post_retention_days, 45);
}

#[test]
fn a_refused_capability_is_a_permanent_fact_about_the_instance() {
    // The peer answered that it does not serve the surface at all; a retry buys the
    // same answer and the reason has to survive in `job.last_error` as that fact.
    let error = classify(InstanceError::UnsupportedCapability {
        feature: "favourites",
        verb: "GET /api/v1/favourites",
    });
    assert!(matches!(error, JobError::Permanent(_)));
    assert_eq!(
        error.message(),
        "this instance does not serve favourites: GET /api/v1/favourites is unavailable"
    );
}

#[test]
fn a_refused_preference_is_a_permanent_fact_about_the_request() {
    let error = classify(InstanceError::PreferenceRefused(
        PreferenceRefusal::InvalidValue {
            key: "posting:default:visibility".to_owned(),
            value: "friends-only".to_owned(),
            allowed: "public, unlisted, private".to_owned(),
        },
    ));
    assert!(matches!(error, JobError::Permanent(_)));
    assert!(error.message().contains("posting:default:visibility"));
}

#[test]
fn remote_acct_rejects_internal_and_ip_origins() {
    for acct in [
        "alice@127.0.0.1",
        "alice@127.0.0.1:6379",
        "alice@169.254.169.254",
        "alice@10.0.0.1",
        "alice@192.168.1.1",
        "alice@[::1]",
        "alice@localhost",
        "alice@redis.nodus.svc:6379",
        "alice@metadata.google.internal",
        "alice@printer.local",
        "alice@evil.example/path",
        "alice@user@evil.example",
        "@mastodon.social",
        "alice@",
    ] {
        assert!(
            remote_acct(acct).is_none(),
            "expected rejected origin in {acct}"
        );
    }
}

#[test]
fn remote_acct_normalizes_public_origins() {
    assert_eq!(
        remote_acct("alice@Mastodon.Social"),
        Some(("alice", "mastodon.social".to_owned()))
    );
    assert_eq!(remote_acct("alice"), None);
}

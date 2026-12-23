//! Pure helpers behind `refresh_profile`: origin parsing, error mapping, and cosine.

use std::collections::HashSet;

use super::origin::{AcctOrigin, classify_origin_lookup, remote_acct};
use super::similarity::cosine;

fn set(ids: &[i64]) -> HashSet<i64> {
    ids.iter().copied().collect()
}

#[test]
fn a_capability_the_remote_does_not_serve_is_permanent() {
    let error = classify_origin_lookup(nodus_client_core::Error::UnsupportedCapability {
        feature: "accounts_search",
        verb: "GET /api/v2/search",
    });
    assert!(matches!(error, crate::handlers::JobError::Permanent(_)));
    assert!(error.message().contains("does not serve accounts_search"));
}

#[test]
fn a_refused_preference_is_permanent_and_names_the_key() {
    let error = classify_origin_lookup(nodus_client_core::Error::PreferenceRefused(
        nodus_client_core::model::PreferenceRefusal::UnknownKey {
            key: "posting:default:language".to_owned(),
        },
    ));
    assert!(matches!(error, crate::handlers::JobError::Permanent(_)));
    assert!(error.message().contains("posting:default:language"));
}

#[test]
fn identical_graphs_are_fully_similar() {
    assert!((cosine(&set(&[1, 2, 3]), &set(&[1, 2, 3])) - 1.0).abs() < f32::EPSILON);
}

#[test]
fn disjoint_graphs_share_nothing() {
    assert!(cosine(&set(&[1, 2]), &set(&[3, 4])).abs() < f32::EPSILON);
}

#[test]
fn one_shared_follow_counts_more_between_small_graphs() {
    // One in common out of two is a stronger claim than one in common out of six,
    // which is the whole reason a long follow list is not automatically a neighbour.
    let small = cosine(&set(&[1, 2]), &set(&[1, 3]));
    let large = cosine(&set(&[1, 2, 3, 4, 5, 6]), &set(&[1, 7, 8, 9, 10, 11]));
    assert!(small > large, "small {small} should beat large {large}");
}

#[test]
fn an_empty_graph_is_like_nothing() {
    assert!(cosine(&set(&[]), &set(&[1])).abs() < f32::EPSILON);
    assert!(cosine(&set(&[1]), &set(&[])).abs() < f32::EPSILON);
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
            matches!(remote_acct(acct), AcctOrigin::Invalid(_)),
            "expected rejected origin in {acct}"
        );
    }
}

#[test]
fn remote_acct_normalizes_public_origins_and_recognizes_local_handles() {
    assert_eq!(remote_acct("alice"), AcctOrigin::Local);
    assert_eq!(
        remote_acct("alice@Mastodon.Social"),
        AcctOrigin::Remote {
            user: "alice",
            host: "mastodon.social".to_owned(),
        }
    );
}

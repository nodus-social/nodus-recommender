//! Tests for the address filter and the operator allowlist.
//!
//! The allowlist and filter are exercised through the pure helpers so the cases do not
//! depend on the process environment. The `PublicResolver` tests go through the
//! production resolver, which reads `NODUS_ALLOW_PRIVATE_HOSTS` from the environment:
//! they assume the test process does not allowlist the hosts it expects to be refused.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::str::FromStr;

use reqwest::dns::{Name, Resolve};

use super::{PublicResolver, filter_addresses, host_is_trusted, parse_trusted_hosts};

fn addresses(raw: &[&str]) -> Vec<SocketAddr> {
    raw.iter()
        .map(|address| SocketAddr::from_str(address).expect("test address parses"))
        .collect()
}

async fn resolves(host: &str) -> bool {
    let name = Name::from_str(host).expect("test host parses");
    PublicResolver.resolve(name).await.is_ok()
}

#[test]
fn parse_trusted_hosts_trims_lowercases_and_drops_blank_entries() {
    let parsed = parse_trusted_hosts(" Nodus.Luxuride.EU. ,, mastodon.luxuride.eu ,");
    let expected = HashSet::from([
        "nodus.luxuride.eu".to_owned(),
        "mastodon.luxuride.eu".to_owned(),
    ]);
    assert_eq!(parsed, expected);
}

#[test]
fn an_empty_allowlist_trusts_no_host() {
    let empty = parse_trusted_hosts("");
    assert!(!host_is_trusted("nodus.luxuride.eu", &empty));
    assert!(!host_is_trusted("localhost", &empty));
}

#[test]
fn allowlisted_hosts_match_ignoring_case_and_the_root_dot() {
    let allowlist = parse_trusted_hosts("nodus.luxuride.eu,mastodon.luxuride.eu");
    assert!(host_is_trusted("nodus.luxuride.eu", &allowlist));
    assert!(host_is_trusted("NODUS.Luxuride.EU.", &allowlist));
    assert!(!host_is_trusted("social.example.org", &allowlist));
    assert!(!host_is_trusted("sub.nodus.luxuride.eu", &allowlist));
}

#[test]
fn an_untrusted_host_keeps_only_its_public_answers() {
    let allowlist = parse_trusted_hosts("nodus.luxuride.eu");
    let answers = addresses(&[
        "93.184.216.34:443",
        "10.0.1.2:443",
        "127.0.0.1:443",
        "[::1]:443",
    ]);
    assert_eq!(
        filter_addresses("social.example.org", answers, &allowlist),
        addresses(&["93.184.216.34:443"])
    );
}

#[test]
fn an_allowlisted_host_keeps_its_private_answers() {
    let allowlist = parse_trusted_hosts("nodus.luxuride.eu");
    let answers = addresses(&["10.0.1.2:443"]);
    for host in ["nodus.luxuride.eu", "NODUS.luxuride.eu."] {
        let kept = filter_addresses(host, answers.clone(), &allowlist);
        assert_eq!(kept, answers, "`{host}` is allowlisted");
    }
}

#[test]
fn a_private_answer_is_dropped_for_the_same_host_without_the_allowlist() {
    let allowlist = parse_trusted_hosts("");
    let answers = addresses(&["10.0.1.2:443", "127.0.0.1:443", "[::1]:443"]);
    let kept = filter_addresses("nodus.luxuride.eu", answers, &allowlist);
    assert_eq!(kept, Vec::<SocketAddr>::new());
}

#[tokio::test]
async fn localhost_is_refused() {
    assert!(!resolves("localhost").await);
}

#[tokio::test]
async fn loopback_private_and_link_local_literals_are_refused() {
    for host in [
        "127.0.0.1",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "::1",
        "fe80::1",
    ] {
        assert!(!resolves(host).await, "`{host}` must not resolve");
    }
}

#[tokio::test]
async fn client_refuses_an_ip_literal_url_before_connecting() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind listener");
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let addr = listener.local_addr().expect("listener address");
    let client = super::builder().build().expect("client");

    let _ = client
        .get(format!("http://{addr}/"))
        .send()
        .await
        .expect_err("an IP-literal URL must not connect");
    match listener.accept() {
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
        other => panic!("IP-literal target was contacted: {other:?}"),
    }
}

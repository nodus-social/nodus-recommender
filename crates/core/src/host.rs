//! Hostname and address validation for outbound instance requests.
//!
//! Every host name accepted from an untrusted source (`X-Instance-Host`, `POST /api/v1/browse`,
//! `/s/{instance}/{status}`, a federated `account.acct`) is interpolated into an
//! `https://{host}/…` URL or stored for the calculator to crawl later. Accepting bare
//! internal names, reserved suffixes, ports, or IP literals would turn the API or
//! calculator into an SSRF primitive, so every entry point uses [`is_plausible_host`].
//!
//! [`is_public_ip`] is the address-level companion: a plausible public name can still
//! resolve to loopback, a private range, or a link-local metadata address (including
//! via DNS rebinding), so outbound clients filter DNS answers through it as well.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Reserved or internal host suffixes that must never be contacted as fediverse
/// instances.
const RESERVED_SUFFIXES: &[&str] = &[
    ".localhost",
    ".local",
    ".internal",
    ".svc",
    ".cluster.local",
    ".localdomain",
    ".arpa",
];

/// Return whether `host` is a syntactically valid, non-internal public FQDN.
///
/// Rejects empty strings, hosts longer than 253 bytes, ports (`:`), schemes, paths,
/// userinfo (`@`), whitespace, IPv4/IPv6 literals (including short/octal/hex IPv4
/// forms), single-label names (missing `.`), trailing/leading/repeated dots, labels
/// with invalid characters or leading/trailing hyphens, and reserved/internal
/// hostnames or suffixes (`localhost`, `.localhost`, `.local`, `.internal`, `.svc`,
/// `.cluster.local`, `.localdomain`, `.arpa`).
pub fn is_plausible_host(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    if host.parse::<IpAddr>().is_ok() {
        return false;
    }

    let lower = host.to_ascii_lowercase();
    if lower == "localhost"
        || RESERVED_SUFFIXES
            .iter()
            .any(|suffix| lower.ends_with(suffix))
    {
        return false;
    }

    let mut label_count = 0usize;
    let mut last_label = "";
    for label in lower.split('.') {
        if !is_valid_label(label) {
            return false;
        }
        last_label = label;
        label_count += 1;
    }

    if label_count < 2 || last_label.len() < 2 {
        return false;
    }

    // Public DNS TLDs cannot be purely numeric (blocks dotted/short/octal IPv4
    // literals), and at least one label must be non-numeric (blocks hex IPv4
    // literals such as `0x7f.0.0.0x1`).
    if last_label.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if lower.split('.').all(is_numeric_ipv4_label) {
        return false;
    }

    true
}

fn is_valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn is_numeric_ipv4_label(label: &str) -> bool {
    if let Some(hex) = label.strip_prefix("0x") {
        !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit())
    } else {
        label.bytes().all(|b| b.is_ascii_digit())
    }
}

/// Return whether `ip` is a public unicast address safe to contact.
///
/// Rejects loopback, private RFC 1918, shared/CGNAT, link-local (cloud metadata),
/// documentation, benchmarking, multicast, broadcast, unspecified and reserved
/// ranges, plus IPv6 unique-local, link-local, multicast and IPv4-mapped forms of
/// any rejected IPv4 address.
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(address) => is_public_ipv4(address),
        IpAddr::V6(address) => is_public_ipv6(address),
    }
}

fn is_public_ipv4(address: Ipv4Addr) -> bool {
    let [a, b, c, d] = address.octets();
    let in_range = |network: [u8; 4], prefix: u32| {
        let mask = if prefix == 0 {
            0
        } else {
            u32::MAX << (32 - prefix)
        };
        let network = u32::from_be_bytes(network);
        (u32::from_be_bytes([a, b, c, d]) & mask) == (network & mask)
    };

    !(in_range([0, 0, 0, 0], 8)
        || in_range([10, 0, 0, 0], 8)
        || in_range([100, 64, 0, 0], 10)
        || in_range([127, 0, 0, 0], 8)
        || in_range([169, 254, 0, 0], 16)
        || in_range([172, 16, 0, 0], 12)
        || in_range([192, 0, 0, 0], 24)
        || in_range([192, 0, 2, 0], 24)
        || in_range([192, 88, 99, 0], 24)
        || in_range([192, 168, 0, 0], 16)
        || in_range([198, 18, 0, 0], 15)
        || in_range([198, 51, 100, 0], 24)
        || in_range([203, 0, 113, 0], 24)
        || in_range([224, 0, 0, 0], 4)
        || in_range([240, 0, 0, 0], 4))
}

fn is_public_ipv6(address: Ipv6Addr) -> bool {
    if let Some(mapped) = address.to_ipv4_mapped() {
        return is_public_ipv4(mapped);
    }
    let segments = address.segments();
    let first = segments[0];
    let is_unspecified = segments == [0; 8];
    let is_loopback = segments == [0, 0, 0, 0, 0, 0, 0, 1];
    // `::a.b.c.d` is the deprecated IPv4-compatible form; reject the whole block
    // rather than let an embedded loopback/private address slip through.
    let is_ipv4_compatible = segments[..6] == [0; 6];
    let is_unique_local = first & 0xfe00 == 0xfc00;
    let is_link_local = first & 0xffc0 == 0xfe80;
    let is_site_local = first & 0xffc0 == 0xfec0;
    let is_multicast = first & 0xff00 == 0xff00;
    let is_documentation = first == 0x2001 && segments[1] == 0x0db8;
    !(is_unspecified
        || is_loopback
        || is_ipv4_compatible
        || is_unique_local
        || is_link_local
        || is_site_local
        || is_multicast
        || is_documentation)
}

#[cfg(test)]
mod tests {
    use super::{is_plausible_host, is_public_ip};
    use std::net::IpAddr;

    #[test]
    fn accepts_public_fqdns() {
        for host in [
            "mastodon.social",
            "Mastodon.Social",
            "social.example.org",
            "social.example.co.uk",
            "a.example",
            "my-instance.example.net",
            "xn--bcher-kva.example",
            "123.example",
            "sub1.sub2.mastodon.online",
        ] {
            assert!(is_plausible_host(host), "expected valid host: {host}");
        }
    }

    #[test]
    fn rejects_ports_schemes_paths_and_userinfo() {
        for host in [
            "localhost:3000",
            "localhost:8080",
            "mastodon.social:443",
            "evil.example:8080",
            "calculator.nodus.svc:8080",
            "127.0.0.1:6379",
            "127.0.0.1:6379/internal",
            "https://mastodon.social",
            "http://evil.example",
            "mastodon.social/api/v1",
            "user@evil.example",
            "evil example",
            " mastodon.social",
            "mastodon.social ",
            "evil.example?foo=bar",
            "evil.example#frag",
        ] {
            assert!(!is_plausible_host(host), "expected rejected host: {host}");
        }
    }

    #[test]
    fn rejects_ip_literals_and_private_ranges() {
        for host in [
            "127.0.0.1",
            "127.0.1.1",
            "127.1",
            "0177.0.0.1",
            "0x7f.0.0.1",
            "0x7f.0.0.0x1",
            "127.0.0.0x1",
            "169.254.169.254",
            "169.254.0.1",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.1.1",
            "100.64.0.1",
            "0.0.0.0",
            "8.8.8.8",
            "::1",
            "[::1]",
            "[fe80::1]",
            "[::ffff:127.0.0.1]",
            "[2001:db8::1]",
        ] {
            assert!(!is_plausible_host(host), "expected rejected IP: {host}");
        }
    }

    #[test]
    fn rejects_single_label_and_reserved_internal_suffixes() {
        for host in [
            "localhost",
            "LOCALHOST",
            "api.localhost",
            "foo.bar.LOCALHOST",
            "redis",
            "calculator",
            "printer.local",
            "my-host.LOCAL",
            "metadata.google.internal",
            "host.docker.internal",
            "db.INTERNAL",
            "redis.nodus.svc",
            "calculator.nodus.SVC",
            "redis.default.svc.cluster.local",
            "api.cluster.local",
            "box.localdomain",
            "router.home.arpa",
        ] {
            assert!(
                !is_plausible_host(host),
                "expected rejected internal host: {host}"
            );
        }
    }

    #[test]
    fn rejects_malformed_labels_and_lengths() {
        let long_label = format!("{}.example", "a".repeat(64));
        let long_host = format!(
            "{}.{}.{}.{}.com",
            "a".repeat(60),
            "b".repeat(60),
            "c".repeat(60),
            "d".repeat(65)
        );
        for host in [
            "",
            ".",
            "..",
            ".mastodon.social",
            "mastodon.social.",
            "mastodon..social",
            "-evil.example",
            "evil-.example",
            "evil.-example",
            "evil.example-",
            "example.a",
            long_label.as_str(),
            long_host.as_str(),
        ] {
            assert!(
                !is_plausible_host(host),
                "expected rejected malformed host: {host}"
            );
        }
    }

    #[test]
    fn rejects_non_public_ip_addresses() {
        for ip in [
            "0.0.0.0",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "192.0.0.1",
            "192.0.2.1",
            "192.168.1.1",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "fc00::1",
            "fe80::1",
            "ff02::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
        ] {
            let parsed: IpAddr = ip.parse().expect("test address parses");
            assert!(!is_public_ip(parsed), "expected rejected address: {ip}");
        }
    }

    #[test]
    fn accepts_public_ip_addresses() {
        for ip in [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "172.32.0.1",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
        ] {
            let parsed: IpAddr = ip.parse().expect("test address parses");
            assert!(is_public_ip(parsed), "expected public address: {ip}");
        }
    }
}

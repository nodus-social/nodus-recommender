//! Outbound HTTP clients that cannot be used as an SSRF primitive.
//!
//! Two gaps can turn a validated host name into an internal network probe: a
//! public-looking name that resolves to loopback/private/link-local
//! space (including DNS rebinding), and an instance answering with a redirect to an
//! internal URL that the HTTP client follows. [`builder`] closes both: every DNS
//! answer is filtered through [`nodus_core::is_public_ip`] unless the host is
//! operator-allowlisted (see below), and redirects are never followed.
//!
//! A proxy rule also refuses any URL whose host is not a plausible public name, which
//! catches IP-literal URLs that `reqwest` would otherwise connect to without
//! consulting the DNS resolver. Callers should still check hosts with
//! [`nodus_core::is_plausible_host`] before building a URL so the failure is named at
//! the boundary instead of surfacing as a transport error.
//!
//! # Operator allowlist
//!
//! A deployment that serves its own instance from the same host cannot reach it over
//! the public address: hairpin NAT from the service container back to the host's own
//! public IP does not work, so `/etc/hosts` maps the deployment's domains to the
//! private bridge address instead, and the public-only filter would then refuse every
//! request to them. The comma-separated host names in `NODUS_ALLOW_PRIVATE_HOSTS` are
//! exempt from that filter: their DNS answers are used as resolved, private ones
//! included. The list is empty unless an operator sets it, so no private host is
//! reachable by default. The proxy rule is unchanged and still requires a plausible
//! public name, so allowlisting an IP literal or an internal suffix does not make it
//! reachable.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::OnceLock;

use nodus_core::{is_plausible_host, is_public_ip};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};

/// An always-refusing loopback sink: non-plausible URLs are redirected to this
/// connection target so reqwest fails instead of connecting to an internal host.
const REFUSED_PROXY: &str = "http://127.0.0.1:0";

/// Comma-separated host names whose private DNS answers are allowed, for a deployment
/// that reaches its own instance through a private bridge address in `/etc/hosts`.
const ALLOW_PRIVATE_HOSTS_ENV: &str = "NODUS_ALLOW_PRIVATE_HOSTS";

/// The parsed [`ALLOW_PRIVATE_HOSTS_ENV`], read once per process so the resolution
/// policy cannot change between two connections of the same client.
static TRUSTED_HOSTS: OnceLock<HashSet<String>> = OnceLock::new();

/// A resolver that hands out public unicast addresses, plus any address for the hosts
/// the operator allowlisted in `NODUS_ALLOW_PRIVATE_HOSTS`.
///
/// Filtering happens after every `lookup_host` answer. For a host not on the
/// allowlist, a host with both public and internal answers only connects to the
/// public ones, and a host with none is refused before a socket is opened. An
/// allowlisted host keeps every answer.
#[derive(Debug, Clone, Copy, Default)]
pub struct PublicResolver;

impl Resolve for PublicResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let resolved = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
            let addresses = filter_addresses(&host, resolved, trusted_hosts());
            if addresses.is_empty() {
                let error = std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("`{host}` resolves only to non-public addresses"),
                );
                return Err(Box::new(error) as Box<dyn std::error::Error + Send + Sync>);
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

/// A client builder with redirects disabled, a DNS filter that keeps only public
/// addresses unless the host is allowlisted, and a proxy rule that sends any
/// non-plausible URL host to a refused loopback port.
///
/// The proxy rule is what catches IP-literal and internal-name URLs before
/// reqwest's connector can skip DNS for an IP literal. `NODUS_ALLOW_PRIVATE_HOSTS`
/// relaxes only the DNS filter, never this rule.
pub fn builder() -> reqwest::ClientBuilder {
    let refused = reqwest::Url::parse(REFUSED_PROXY).expect("the refused proxy URL is valid");
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(PublicResolver)
        .proxy(reqwest::Proxy::custom(move |url| match url.host_str() {
            Some(host) if is_plausible_host(host) => None,
            _ => Some(refused.clone()),
        }))
}

/// Keep the `lookup_host` answers the policy permits for `host`: every answer for an
/// allowlisted host, public unicast addresses only for anything else.
fn filter_addresses(
    host: &str,
    answers: impl IntoIterator<Item = SocketAddr>,
    allowlist: &HashSet<String>,
) -> Vec<SocketAddr> {
    let answers = answers.into_iter();
    if host_is_trusted(host, allowlist) {
        answers.collect()
    } else {
        answers
            .filter(|address| is_public_ip(address.ip()))
            .collect()
    }
}

/// Whether `host` is named in `allowlist`, comparing the normalised forms both sides
/// were reduced to.
fn host_is_trusted(host: &str, allowlist: &HashSet<String>) -> bool {
    allowlist.contains(normalise_host(host).as_str())
}

/// The operator allowlist, parsed on first use.
fn trusted_hosts() -> &'static HashSet<String> {
    TRUSTED_HOSTS.get_or_init(|| match std::env::var(ALLOW_PRIVATE_HOSTS_ENV) {
        Ok(raw) => parse_trusted_hosts(&raw),
        Err(_) => HashSet::new(),
    })
}

/// Parse the comma-separated allowlist, dropping blank entries.
fn parse_trusted_hosts(raw: &str) -> HashSet<String> {
    raw.split(',')
        .map(normalise_host)
        .filter(|host| !host.is_empty())
        .collect()
}

/// Reduce a host name to the form allowlist entries and lookups compare in: trimmed,
/// lower-cased, and without the root label's trailing dot.
fn normalise_host(host: &str) -> String {
    host.trim().trim_end_matches('.').to_ascii_lowercase()
}

#[cfg(test)]
mod tests;

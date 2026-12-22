//! Outbound HTTP clients that cannot be used as an SSRF primitive.
//!
//! Two gaps can turn a validated host name into an internal network probe: a
//! public-looking name that resolves to loopback/private/link-local
//! space (including DNS rebinding), and an instance answering with a redirect to an
//! internal URL that the HTTP client follows. [`builder`] closes both: every DNS
//! answer is filtered through [`nodus_core::is_public_ip`], and redirects are never
//! followed.
//!
//! A proxy rule also refuses any URL whose host is not a plausible public name, which
//! catches IP-literal URLs that `reqwest` would otherwise connect to without
//! consulting the DNS resolver. Callers should still check hosts with
//! [`nodus_core::is_plausible_host`] before building a URL so the failure is named at
//! the boundary instead of surfacing as a transport error.

use std::net::SocketAddr;

use nodus_core::{is_plausible_host, is_public_ip};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};

/// An always-refusing loopback sink: non-plausible URLs are redirected to this
/// connection target so reqwest fails instead of connecting to an internal host.
const REFUSED_PROXY: &str = "http://127.0.0.1:0";

/// A resolver that only hands out public unicast addresses.
///
/// Filtering happens after every `lookup_host` answer, so a host with both public
/// and internal answers only connects to the public ones, and a host with none is
/// refused before a socket is opened.
#[derive(Debug, Clone, Copy, Default)]
pub struct PublicResolver;

impl Resolve for PublicResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let resolved = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
            let addresses: Vec<SocketAddr> = resolved
                .filter(|address| is_public_ip(address.ip()))
                .collect();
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

/// A client builder with redirects disabled, public-only DNS resolution, and a
/// proxy rule that sends any non-plausible URL host to a refused loopback port.
///
/// The proxy rule is what catches IP-literal and internal-name URLs before
/// reqwest's connector can skip DNS for an IP literal.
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

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use reqwest::dns::{Name, Resolve};

    use super::PublicResolver;

    async fn resolves(host: &str) -> bool {
        let name = Name::from_str(host).expect("test host parses");
        PublicResolver.resolve(name).await.is_ok()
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
}

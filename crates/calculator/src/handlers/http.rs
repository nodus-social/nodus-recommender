//! Outbound HTTP client construction shared by the calculator handlers.
//!
//! Every transport uses [`client`], so a redirect or a private DNS answer is
//! refused everywhere a crawler talks to an instance, unless the host is
//! allowlisted in `NODUS_ALLOW_PRIVATE_HOSTS` — including the remote `account.acct`
//! origins that are chosen by other instances.

use std::time::Duration;

/// How long one instance request may take before the transport gives up.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

/// The client a transport should use: the caller-supplied override when one is
/// configured, otherwise the SSRF-hardened default (redirects disabled,
/// public-only DNS resolution unless the host is allowlisted in
/// `NODUS_ALLOW_PRIVATE_HOSTS`).
pub(crate) fn client(overridden: Option<&reqwest::Client>) -> reqwest::Client {
    overridden.cloned().unwrap_or_else(|| {
        nodus_net::builder()
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("nodus-calculator/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("the TLS stack must be usable")
    })
}

/// Parse the instance base URL for `host`.
///
/// Production goes through [`nodus_client_core::Instance::parse`], which keeps
/// federation HTTPS-only except for loopback development hosts. The test client
/// override may also drive a plain-HTTP loopback mock through a public-looking mock
/// hostname, because the mock's resolver maps that name to its loopback address.
pub(crate) fn instance(
    host: &str,
    scheme: &str,
    overridden: Option<&reqwest::Client>,
) -> Result<nodus_client_core::Instance, String> {
    if overridden.is_some() && scheme.eq_ignore_ascii_case("http") {
        let mut instance = nodus_client_core::Instance::parse(&format!("https://{host}"))
            .map_err(|error| error.to_string())?;
        instance
            .base
            .set_scheme("http")
            .map_err(|()| format!("`{host}` cannot be reached over plain http"))?;
        return Ok(instance);
    }
    nodus_client_core::Instance::parse(&format!("{scheme}://{host}"))
        .map_err(|error| error.to_string())
}

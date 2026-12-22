//! Hostname validation for outbound instance requests.
//!
//! The implementation lives in [`nodus_core::host`] so the calculator can apply the
//! same guard to federated `account.acct` origins. It is re-exported here so
//! `crate::host` stays the entry point for the HTTP surface.

pub use nodus_core::host::is_plausible_host;

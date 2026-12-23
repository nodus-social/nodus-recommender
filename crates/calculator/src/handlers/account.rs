//! Account fields shared by every path that turns an instance document into a row.
//!
//! `account.following_count` and `account.last_status_at` are ranking inputs: the
//! reference coverage gate divides the stored follow count by the first, and
//! freshness reads the second. They are mapped here so a crawl path cannot fill in
//! the fields it happens to notice while leaving these two at the column defaults.

use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// Narrows a count the instance reports as `u64` into the `integer` column.
///
/// Saturating rather than failing: an implausible count is not a reason to drop the
/// account, and ranking only reads its magnitude.
pub(super) fn saturating_count(value: u64) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

/// Parses the RFC 3339 `last_status_at` an instance reports.
///
/// A missing, blank or malformed timestamp becomes `None`; the upsert keeps the
/// stored value in that case, so one bad field cannot erase a known recency.
pub(super) fn parse_last_status_at(raw: Option<&str>) -> Option<OffsetDateTime> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    OffsetDateTime::parse(raw, &Rfc3339).ok()
}

#[cfg(test)]
mod tests;

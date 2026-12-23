use super::{parse_last_status_at, saturating_count};

#[test]
fn an_rfc3339_timestamp_is_parsed() {
    let parsed = parse_last_status_at(Some("2024-05-01T12:34:56Z")).expect("valid timestamp");
    assert_eq!(parsed.unix_timestamp(), 1_714_566_896);
}

#[test]
fn a_missing_blank_or_malformed_timestamp_is_none() {
    assert_eq!(parse_last_status_at(None), None);
    assert_eq!(parse_last_status_at(Some("")), None);
    assert_eq!(parse_last_status_at(Some("  ")), None);
    assert_eq!(parse_last_status_at(Some("yesterday")), None);
}

#[test]
fn a_count_above_the_column_range_saturates() {
    assert_eq!(saturating_count(0), 0);
    assert_eq!(saturating_count(42), 42);
    assert_eq!(saturating_count(u64::MAX), i32::MAX);
}

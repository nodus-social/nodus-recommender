//! Mapping an instance status onto a `status` row.
//!
//! The pure half of `refresh_account`: visibility, counts and timestamp. Nothing
//! here touches the network or the database, so the unit tests can pin the only
//! rule that can silently ingest a post we must not keep.

use nodus_client_core::model::{MediaAttachment, MediaKind, Status, Visibility};
use nodus_shared::{PostEmoji, PostMedia};
use nodus_store::statuses::NewStatus;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// Keep one status if it is publicly readable, as a row the store can write.
///
/// A status whose id or timestamp does not parse is dropped rather than failing
/// the page: one malformed item must not cost the whole sweep. Counts saturate at
/// `i32::MAX` because the table stores `integer`; a broken counter is visibly
/// wrong instead of silently zero.
///
/// The SDK's [`Status`] does not model Mastodon's `language` field yet, so the
/// nullable column is left empty here; adding it to the model is a one-line change
/// once the transports parse it.
pub(crate) fn map_status(
    instance_host: &str,
    account_id: i64,
    status: &Status,
) -> Option<NewStatus> {
    if !matches!(status.visibility, Visibility::Public | Visibility::Unlisted) {
        return None;
    }
    // Verbatim, never hashed: the id has to survive a round trip to the instance.
    let remote_id = status.id.clone();
    if remote_id.trim().is_empty() {
        return None;
    }
    let published_at = OffsetDateTime::parse(&status.created_at, &Rfc3339).ok()?;

    Some(NewStatus {
        instance_host: instance_host.to_owned(),
        remote_id,
        account_id,
        content: status.content.clone(),
        visibility: status.visibility.as_str().to_owned(),
        favourites_count: count(status.favourites_count),
        reblogs_count: count(status.reblogs_count),
        replies_count: count(status.replies_count),
        language: None,
        published_at,
        url: status.url.clone(),
        media: status.media_attachments.iter().map(post_media).collect(),
        sensitive: status.sensitive,
        spoiler_text: status.spoiler_text.clone(),
        emojis: status.emojis.iter().map(post_emoji).collect(),
    })
}

/// The wire shape keeps Mastodon's `type` spelling between the two structs.
fn post_media(media: &MediaAttachment) -> PostMedia {
    PostMedia {
        id: media.id.clone(),
        kind: match media.kind {
            MediaKind::Image => "image",
            MediaKind::Video => "video",
            MediaKind::Gifv => "gifv",
            MediaKind::Audio => "audio",
            MediaKind::Unknown => "unknown",
        }
        .to_owned(),
        url: media.url.clone(),
        preview_url: media.preview_url.clone(),
        description: media.description.clone(),
        blurhash: media.blurhash.clone(),
        meta_width: media.meta_width,
        meta_height: media.meta_height,
    }
}

fn post_emoji(emoji: &nodus_client_core::model::CustomEmoji) -> PostEmoji {
    PostEmoji {
        shortcode: emoji.shortcode.clone(),
        url: emoji.url.clone(),
        static_url: emoji.static_url.clone(),
    }
}

/// A `u64` counter narrowed to the table's `integer` column, saturating.
fn count(value: u64) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

//! Fetch a public status and reduce it to what a preview needs.
//!
//! The instance is the only source: we do not store other people's post bodies for
//! a whole retention window just to be able to unfurl a link. The request is
//! unauthenticated, so the instance applies its own visibility rules and we cannot
//! accidentally preview something the reader is not allowed to see.

use std::time::Duration;

use serde::{Deserialize, Deserializer};

/// The longest description a preview carries.
///
/// Every platform truncates somewhere and each one differently, so the limit here
/// is the smallest that still reads like a sentence — 240 characters fits a chat
/// client's two-line preview without being cut mid-word by us.
const DESCRIPTION_LIMIT: usize = 240;

/// Most images a preview carries.
///
/// Four is the point where a post stops being summarised and starts being republished,
/// and it matches what an instance lets a single post attach.
pub const MAX_IMAGES: usize = 4;

/// Most boost wrappers [`reduce`] unwraps before using the last one it reached.
///
/// A boost wraps one original status, and instances do not nest boosts. The cap is
/// only here so a malformed chain cannot turn into an unbounded walk; eight is far
/// beyond any real status.
const MAX_REBLOG_DEPTH: usize = 8;

/// One status, ready to be rendered as a page and cached.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Unfurl {
    /// `Display name (@user@host)`, or the acct alone when the display name is empty.
    pub title: String,
    /// Post text with markup removed, trimmed to [`DESCRIPTION_LIMIT`].
    pub description: String,
    /// Preview images: the post's attachments, else the author's avatar.
    ///
    /// Capped at [`MAX_IMAGES`] because a preview is a summary: a chat client shows one
    /// picture per embed, and a crawler that shows four has already spent more attention
    /// than the post earned. The order is the post's own, so the first image is the one
    /// a client that only reads one will show.
    #[serde(default)]
    pub images: Vec<String>,
    /// The post on its own instance — the canonical destination, and what a reader
    /// who is already on that instance should open.
    pub canonical: String,
    /// `@user@host`, for the byline.
    pub author_acct: String,
    /// Publish time as the instance reported it. Not parsed: it is displayed, not
    /// compared, and re-formatting someone else's ISO timestamp is a way to be wrong.
    pub published_at: String,
}

/// Why a status could not be unfurled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnfurlError {
    /// The instance does not know the post, or will not show it to an anonymous
    /// reader. Deliberately one variant: distinguishing them would tell a stranger
    /// whether a private post exists.
    NotFound,
    /// The instance answered, but with something this code cannot read.
    Decode,
    /// The instance did not answer in time or refused the connection.
    Unreachable,
}

impl UnfurlError {
    /// The wire name, for logs and the cache.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::Decode => "decode",
            Self::Unreachable => "unreachable",
        }
    }

    /// The inverse of [`Self::reason`]. An unknown name is treated as a miss that
    /// should be retried, not as a permanent answer.
    #[must_use]
    pub fn from_reason(reason: &str) -> Self {
        match reason {
            "decode" => Self::Decode,
            "unreachable" => Self::Unreachable,
            _ => Self::NotFound,
        }
    }
}

/// Fetch `https://<host>/api/v1/statuses/<id>` and reduce it.
///
/// # Errors
///
/// Returns [`UnfurlError`] for a missing, non-public, unreadable or unreachable
/// status.
pub async fn fetch(
    http: &reqwest::Client,
    host: &str,
    status_id: &str,
) -> Result<Unfurl, UnfurlError> {
    let url = format!("https://{host}/api/v1/statuses/{status_id}");
    let response = http
        .get(&url)
        .timeout(Duration::from_secs(5))
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|_| UnfurlError::Unreachable)?;

    let status = response.status();
    if !status.is_success() {
        // 401/403/404 all mean "not for you"; 5xx means "ask again later".
        return Err(if status.is_server_error() {
            UnfurlError::Unreachable
        } else {
            UnfurlError::NotFound
        });
    }

    let wire: Wire = response.json().await.map_err(|_| UnfurlError::Decode)?;
    reduce(&wire, host, status_id)
}

/// Find the public status a boost points at.
///
/// A boost's wrapper carries its own visibility but not the post: `content` and
/// `media_attachments` live on the nested `reblog`. Every link in the chain must be
/// public, so a wrapper cannot launder a followers-only original. The depth cap
/// keeps a malformed chain from walking forever; reaching it falls back to the
/// last readable wrapper instead of looping.
fn unwrap_reblog(wire: &Wire) -> Result<&Wire, UnfurlError> {
    let mut current = wire;
    let mut depth = 0usize;
    loop {
        // An unauthenticated GET should only ever return public or unlisted posts,
        // but the value is checked rather than trusted: a misconfigured instance
        // must not be able to make this page publish a followers-only post.
        if !matches!(current.visibility.as_str(), "public" | "unlisted") {
            return Err(UnfurlError::NotFound);
        }
        let Some(reblog) = current.reblog.as_deref() else {
            return Ok(current);
        };
        if depth >= MAX_REBLOG_DEPTH {
            return Ok(current);
        }
        depth += 1;
        current = reblog;
    }
}

/// Narrow a parsed status into an [`Unfurl`].
///
/// Separated from the request so the decisions below are testable without a server.
fn reduce(wire: &Wire, host: &str, status_id: &str) -> Result<Unfurl, UnfurlError> {
    let status = unwrap_reblog(wire)?;

    let account = &status.account;
    let display = account.display_name.trim();
    let title = if display.is_empty() {
        account.acct.clone()
    } else {
        format!("{display} (@{})", account.acct)
    };

    let canonical = status
        .url
        .clone()
        .filter(|url| url.starts_with("https://"))
        .unwrap_or_else(|| format!("https://{host}/@{}/{status_id}", account.acct));

    let mut images: Vec<String> = status
        .media_attachments
        .iter()
        .map(|media| media.preview_url.as_str())
        .filter(|url| url.starts_with("https://"))
        .take(MAX_IMAGES)
        .map(ToOwned::to_owned)
        .collect();
    if images.is_empty() {
        // A post without media still deserves a picture in the preview, and the author's
        // avatar is the only one that is ours to show.
        let avatar = account.avatar_static.as_str();
        if avatar.starts_with("https://") {
            images.push(avatar.to_owned());
        }
    }

    Ok(Unfurl {
        title,
        description: plain_text(&status.content, DESCRIPTION_LIMIT),
        images,
        canonical,
        author_acct: account.acct.clone(),
        published_at: status.created_at.clone(),
    })
}

/// Reduce instance HTML to a single line of text.
///
/// The instance's `content` is HTML it has already sanitized, but it is HTML we do
/// not want in a preview: tags would show up as literal text in every client that
/// escapes them, and links would eat the character budget. Removing tags here is
/// not a safety measure — [`super::render`] escapes everything it emits — it is a
/// readability measure, which is why it is allowed to be approximate.
fn plain_text(html: &str, limit: usize) -> String {
    let mut text = String::with_capacity(html.len());
    let mut in_tag = false;
    let mut pending_space = false;

    for ch in html.chars() {
        match ch {
            '<' => {
                in_tag = true;
                // A tag is a word boundary: "<p>one</p><p>two</p>" must not become
                // "onetwo".
                pending_space = true;
            }
            '>' if in_tag => in_tag = false,
            _ if in_tag => {}
            _ => {
                if ch.is_whitespace() {
                    pending_space = true;
                } else {
                    if pending_space && !text.is_empty() {
                        text.push(' ');
                    }
                    pending_space = false;
                    text.push(ch);
                }
            }
        }
    }

    let decoded = decode_entities(&text);
    truncate(&decoded, limit)
}

/// Undo the entity references Mastodon emits in post bodies.
///
/// A deliberately short list: these are the ones that appear in ordinary text and
/// that would otherwise be visible as `&amp;`. Entity decoding is not a sanitizer,
/// and treating it as one is how double-decoding bugs start — the output is escaped
/// again at render time regardless.
fn decode_entities(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(index) = rest.find('&') {
        out.push_str(&rest[..index]);
        let tail = &rest[index..];
        let (decoded, consumed) = if tail.starts_with("&amp;") {
            ("&", 5)
        } else if tail.starts_with("&lt;") {
            ("<", 4)
        } else if tail.starts_with("&gt;") {
            (">", 4)
        } else if tail.starts_with("&quot;") {
            ("\"", 6)
        } else if tail.starts_with("&#39;") || tail.starts_with("&apos;") {
            ("'", 6)
        } else if tail.starts_with("&nbsp;") {
            (" ", 6)
        } else {
            out.push('&');
            rest = &tail[1..];
            continue;
        };
        out.push_str(decoded);
        rest = &tail[consumed..];
    }
    out.push_str(rest);
    out
}

/// Cut at a character boundary, appending an ellipsis only when something was cut.
fn truncate(text: &str, limit: usize) -> String {
    // `char_indices` gives byte offsets, so the slice below cannot split a character
    // even though the limit counts characters.
    let Some((index, _)) = text.char_indices().nth(limit) else {
        return text.to_owned();
    };
    let mut out = String::with_capacity(index + '…'.len_utf8());
    out.push_str(&text[..index]);
    out.push('…');
    out
}

/// The subset of the status payload a preview needs.
///
/// Unknown fields are ignored, which is what keeps this working when the instance is
/// on a newer version than us.
#[derive(Debug, Deserialize)]
struct Wire {
    content: String,
    created_at: String,
    visibility: String,
    #[serde(default)]
    url: Option<String>,
    account: WireAccount,
    #[serde(default)]
    media_attachments: Vec<WireMedia>,
    /// The boosted status when this payload is a boost wrapper.
    ///
    /// Parsed leniently: a malformed nested status falls back to the wrapper
    /// instead of failing the whole unfurl.
    #[serde(default, deserialize_with = "deserialize_reblog")]
    reblog: Option<Box<Wire>>,
}

/// Deserialize `reblog`, treating an unreadable nested status as absent.
fn deserialize_reblog<'de, D>(deserializer: D) -> Result<Option<Box<Wire>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(value
        .and_then(|value| serde_json::from_value::<Wire>(value).ok())
        .map(Box::new))
}

#[derive(Debug, Deserialize)]
struct WireAccount {
    acct: String,
    #[serde(default)]
    display_name: String,
    #[serde(default)]
    avatar_static: String,
}

#[derive(Debug, Deserialize)]
struct WireMedia {
    preview_url: String,
}

#[cfg(test)]
mod tests;

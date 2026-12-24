use super::*;

fn wire(visibility: &str, content: &str) -> Wire {
    Wire {
        content: content.to_owned(),
        created_at: "2026-11-07T00:00:00.000Z".to_owned(),
        visibility: visibility.to_owned(),
        url: Some("https://mastodon.social/@ada/1".to_owned()),
        account: WireAccount {
            acct: "ada@mastodon.social".to_owned(),
            display_name: "Ada".to_owned(),
            avatar_static: "https://files.example/ada.png".to_owned(),
        },
        media_attachments: Vec::new(),
        reblog: None,
    }
}

#[test]
fn a_followers_only_post_is_never_previewed() {
    let result = reduce(&wire("private", "<p>secret</p>"), "mastodon.social", "1");
    assert_eq!(result, Err(UnfurlError::NotFound));
}

#[test]
fn markup_becomes_readable_text() {
    assert_eq!(
        plain_text("<p>one</p><p>two &amp; three</p>", 240),
        "one two & three"
    );
    assert_eq!(plain_text("  spaced\n\tout  ", 240), "spaced out");
}

#[test]
fn truncation_respects_char_boundaries() {
    let text = "é".repeat(10);
    let cut = truncate(&text, 3);
    assert_eq!(cut, "ééé…");
    assert_eq!(truncate("abc", 3), "abc");
}

#[test]
fn a_missing_display_name_falls_back_to_the_acct() {
    let mut post = wire("public", "<p>hi</p>");
    post.account.display_name = "   ".to_owned();
    let unfurl = reduce(&post, "mastodon.social", "1").expect("reduces");
    assert_eq!(unfurl.title, "ada@mastodon.social");
}

#[test]
fn the_avatar_stands_in_when_a_post_has_no_media() {
    let mut post = wire("public", "<p>hi</p>");
    post.account.avatar_static = "http://insecure.example/ada.png".to_owned();
    let unfurl = reduce(&post, "mastodon.social", "1").expect("reduces");
    assert!(
        unfurl.images.is_empty(),
        "an http image would be blocked anyway"
    );

    post.account.avatar_static = "https://files.example/ada.png".to_owned();
    let unfurl = reduce(&post, "mastodon.social", "1").expect("reduces");
    assert_eq!(unfurl.images, vec!["https://files.example/ada.png"]);
}

#[test]
fn every_attachment_becomes_a_preview_image_up_to_the_cap() {
    let mut post = wire("public", "<p>hi</p>");
    post.media_attachments = (0..6)
        .map(|index| WireMedia {
            preview_url: format!("https://files.example/{index}.png"),
        })
        .collect();
    let unfurl = reduce(&post, "mastodon.social", "1").expect("reduces");
    assert_eq!(
        unfurl.images.len(),
        MAX_IMAGES,
        "a preview summarises, it does not republish"
    );
    assert_eq!(unfurl.images[0], "https://files.example/0.png");
}

#[test]
fn media_replaces_the_avatar_rather_than_joining_it() {
    let mut post = wire("public", "<p>hi</p>");
    post.account.avatar_static = "https://files.example/ada.png".to_owned();
    post.media_attachments = vec![WireMedia {
        preview_url: "https://files.example/post.png".to_owned(),
    }];
    let unfurl = reduce(&post, "mastodon.social", "1").expect("reduces");
    assert_eq!(unfurl.images, vec!["https://files.example/post.png"]);
}

#[test]
fn a_post_without_a_canonical_url_gets_one_built() {
    let mut post = wire("public", "<p>hi</p>");
    post.url = None;
    let unfurl = reduce(&post, "mastodon.social", "42").expect("reduces");
    assert_eq!(
        unfurl.canonical,
        "https://mastodon.social/@ada@mastodon.social/42"
    );
}

#[test]
fn a_boost_reduces_to_the_status_it_wraps() {
    let mut wrapper = wire("public", "");
    let mut inner = wire("public", "<p>the boosted post</p>");
    inner.created_at = "2026-11-06T12:00:00.000Z".to_owned();
    inner.url = Some("https://remote.example/@bob/9".to_owned());
    inner.account = WireAccount {
        acct: "bob@remote.example".to_owned(),
        display_name: "Bob".to_owned(),
        avatar_static: "https://files.example/bob.png".to_owned(),
    };
    inner.media_attachments = vec![WireMedia {
        preview_url: "https://files.example/post.png".to_owned(),
    }];
    wrapper.reblog = Some(Box::new(inner));

    let unfurl = reduce(&wrapper, "mastodon.social", "1").expect("reduces");
    assert_eq!(unfurl.title, "Bob (@bob@remote.example)");
    assert_eq!(unfurl.description, "the boosted post");
    assert_eq!(unfurl.images, vec!["https://files.example/post.png"]);
    assert_eq!(unfurl.canonical, "https://remote.example/@bob/9");
    assert_eq!(unfurl.author_acct, "bob@remote.example");
    assert_eq!(unfurl.published_at, "2026-11-06T12:00:00.000Z");
}

#[test]
fn a_boost_with_either_side_private_is_not_previewed() {
    let mut public_wrapper = wire("public", "");
    public_wrapper.reblog = Some(Box::new(wire("private", "<p>secret</p>")));
    assert_eq!(
        reduce(&public_wrapper, "mastodon.social", "1"),
        Err(UnfurlError::NotFound)
    );

    let mut private_wrapper = wire("private", "");
    private_wrapper.reblog = Some(Box::new(wire("public", "<p>visible</p>")));
    assert_eq!(
        reduce(&private_wrapper, "mastodon.social", "1"),
        Err(UnfurlError::NotFound)
    );
}

#[test]
fn a_missing_reblog_still_reduces_the_wrapper() {
    let wrapper = wire("public", "<p>standalone</p>");
    assert!(wrapper.reblog.is_none());
    let unfurl = reduce(&wrapper, "mastodon.social", "1").expect("reduces");
    assert_eq!(unfurl.description, "standalone");
}

#[test]
fn a_valid_json_reblog_is_read_and_reduced() {
    let raw = serde_json::json!({
        "content": "",
        "created_at": "2026-11-07T00:00:00.000Z",
        "visibility": "public",
        "account": { "acct": "ada@mastodon.social" },
        "reblog": {
            "content": "<p>inner</p>",
            "created_at": "2026-11-06T00:00:00.000Z",
            "visibility": "public",
            "url": "https://remote.example/@bob/9",
            "account": { "acct": "bob@remote.example", "display_name": "Bob" },
            "media_attachments": [
                { "preview_url": "https://files.example/inner.png" }
            ]
        }
    });
    let parsed: Wire = serde_json::from_value(raw).expect("parses");
    let unfurl = reduce(&parsed, "mastodon.social", "1").expect("reduces");
    assert_eq!(unfurl.description, "inner");
    assert_eq!(unfurl.images, vec!["https://files.example/inner.png"]);
    assert_eq!(unfurl.canonical, "https://remote.example/@bob/9");
}

#[test]
fn a_malformed_reblog_falls_back_to_the_wrapper() {
    let raw = serde_json::json!({
        "content": "<p>wrapper text</p>",
        "created_at": "2026-11-07T00:00:00.000Z",
        "visibility": "public",
        "account": { "acct": "ada@mastodon.social" },
        "reblog": { "content": 42 }
    });
    let parsed: Wire = serde_json::from_value(raw).expect("malformed reblog is ignored");
    assert!(parsed.reblog.is_none());
    let unfurl = reduce(&parsed, "mastodon.social", "1").expect("reduces");
    assert_eq!(unfurl.description, "wrapper text");
}

#[test]
fn an_absurd_reblog_chain_stops_in_bounded_time() {
    let mut status = wire("public", "<p>deep</p>");
    let chain_depth = MAX_REBLOG_DEPTH + 4;
    for _ in 0..chain_depth {
        let mut wrapper = wire("public", "");
        wrapper.reblog = Some(Box::new(status));
        status = wrapper;
    }
    let unfurl = reduce(&status, "mastodon.social", "1").expect("stops at the cap");
    assert_eq!(unfurl.description, "");
}

#[test]
fn the_shared_page_shows_the_boosted_body_not_an_empty_wrapper() {
    let mut wrapper = wire("public", "");
    let mut inner = wire("public", "<p>boosted body</p>");
    inner.media_attachments = vec![WireMedia {
        preview_url: "https://files.example/inner.png".to_owned(),
    }];
    wrapper.reblog = Some(Box::new(inner));

    let unfurl = reduce(&wrapper, "mastodon.social", "1").expect("reduces");
    let html =
        super::super::render::page(&unfurl, "https://nodus.example/s/mastodon.social/1", "/");
    assert!(html.contains("<p class=\"body\">boosted body</p>"));
    assert!(html.contains("https://files.example/inner.png"));
}

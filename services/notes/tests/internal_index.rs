//! The internal index route of a connection (workspace change `add-site-publications`, design D3,
//! tasks 4.1 and 4.3): `GET /internal/connections/{connection}/files` on the loopback domain
//! listener, which only `ratatoskr-sites` calls.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test assertions read the answers they wait for"
)]

mod support;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::support::channel::{OTHER_OWNER, OWNER, sha256};
use crate::support::writes::Writer;
use crate::support::{free_address, run_service, send_tcp};

const HOME: &[u8] = b"---\ntitle: Home\ntags: [site]\n---\n# Home\n\n## Part\n\nSee [[Beta#Section One|beta]], ![[photo.png]] and [[Missing]]. #topic\n\nA block. ^blk1\n";
const BETA: &[u8] = b"# Beta\n\n## Section One\n";
const PHOTO: &[u8] = b"\x89PNG\r\n\x1a\n not a real image";

/// The file of `answer` at `path`.
fn file<'a>(answer: &'a Value, path: &str) -> &'a Value {
    answer["files"]
        .as_array()
        .and_then(|files| files.iter().find(|file| file["path"] == path))
        .unwrap_or(&Value::Null)
}

#[tokio::test]
async fn index_route_returns_resolved_links_embeds_frontmatter_and_revision() {
    let writer = Writer::new().await;
    let connection = writer
        .vault(&[
            ("Home.md", HOME),
            ("Notes/Beta.md", BETA),
            ("photo.png", PHOTO),
        ])
        .await;
    let api = free_address();
    let route = format!("/internal/connections/{connection}/files?owner={OWNER}");
    let request = send_tcp(api, Method::GET, &route, OWNER, None);
    let (answer, stopped) = run_service(
        &writer.channel.fixture,
        &writer.channel.systemd,
        request,
        api,
    )
    .await;
    assert!(stopped, "serve stops without a failure");

    assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.body);
    let home = file(&answer.body, "Home.md");
    assert_eq!(
        home["revision"],
        json!({
            "owner_service": "ratatoskr-notes",
            "digest": { "algorithm": "sha256", "hex": sha256(HOME) },
            "media_type": "text/markdown",
            "length_bytes": HOME.len(),
        }),
        "the current revision of the note"
    );
    assert_eq!(
        home["frontmatter"],
        json!({ "title": "Home", "tags": ["site"] })
    );
    assert_eq!(home["tags"], json!(["#site", "#topic"]));
    assert_eq!(
        home["headings"],
        json!([{ "level": 1, "heading": "Home" }, { "level": 2, "heading": "Part" }])
    );
    assert_eq!(home["blocks"], json!(["blk1"]));
    assert_eq!(
        home["links"],
        json!([
            { "link": "Beta#Section One", "display_text": "beta", "form": "wiki", "target": "Notes/Beta.md" },
            { "link": "Missing", "display_text": "Missing", "form": "wiki", "target": null },
        ]),
        "each link names the file that it resolves to, or null"
    );
    assert_eq!(
        home["embeds"],
        json!([
            { "link": "photo.png", "display_text": "photo.png", "form": "wiki", "target": "photo.png" },
        ])
    );

    let photo = file(&answer.body, "photo.png");
    assert_eq!(photo["revision"]["digest"]["hex"], sha256(PHOTO));
    assert_eq!(photo["revision"]["media_type"], "image/png");
    assert_eq!(photo["frontmatter"], Value::Null);
    assert_eq!(photo["links"], json!([]));
    assert_eq!(
        answer.body["files"].as_array().map(Vec::len),
        Some(3),
        "every present file of the connection: {:?}",
        answer.body
    );

    writer.cleanup().await;
}

/// The status and the body of `GET path` on the domain router, from the peer `peer`.
async fn get_from(writer: &Writer, path: &str, peer: &str) -> (StatusCode, Vec<u8>) {
    send_from(writer, Method::GET, path, peer).await
}

/// The status and the body of `method path` on the domain router, from the peer `peer`.
async fn send_from(
    writer: &Writer,
    method: Method,
    path: &str,
    peer: &str,
) -> (StatusCode, Vec<u8>) {
    send_with_headers(writer, method, path, peer, &[]).await
}

/// [`send_from`] with the request headers `headers`.
async fn send_with_headers(
    writer: &Writer,
    method: Method,
    path: &str,
    peer: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Vec<u8>) {
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;
    let mut builder = axum::http::Request::builder().method(method).uri(path);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let mut request = builder.body(axum::body::Body::empty()).expect("a request");
    let address: std::net::SocketAddr = peer.parse().expect("a peer address");
    request
        .extensions_mut()
        .insert(axum::extract::ConnectInfo(address));
    let response = writer
        .channel
        .router
        .clone()
        .oneshot(request)
        .await
        .expect("the router answers");
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("a body")
        .to_bytes();
    (status, body.to_vec())
}

#[tokio::test]
async fn internal_route_refuses_a_non_loopback_peer() {
    let writer = Writer::new().await;
    let connection = writer.vault(&[("Home.md", HOME)]).await;
    let route = format!("/internal/connections/{connection}/files?owner={OWNER}");

    let (status, _) = get_from(&writer, &route, "127.0.0.1:50000").await;
    assert_eq!(status, StatusCode::OK, "a loopback peer reads the index");
    let (status, _) = get_from(&writer, &route, "[::1]:50000").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "an IPv6 loopback peer reads the index"
    );

    let unknown = get_from(&writer, "/internal/unknown", "192.0.2.10:50000").await;
    for peer in ["192.0.2.10:50000", "[2001:db8::1]:50000"] {
        assert_eq!(
            get_from(&writer, &route, peer).await,
            unknown,
            "the route answers {peer} exactly as an unknown route"
        );
        assert_eq!(
            send_from(&writer, Method::POST, &route, peer).await,
            send_from(&writer, Method::POST, "/internal/unknown", peer).await,
            "another method from {peer} is also an unknown route"
        );
    }

    writer.cleanup().await;
}

#[tokio::test]
async fn the_peer_address_alone_decides() {
    let writer = Writer::new().await;
    let connection = writer.vault(&[("Home.md", HOME)]).await;
    let route = format!("/internal/connections/{connection}/files?owner={OWNER}");
    let unknown = get_from(&writer, "/internal/unknown", "192.0.2.10:50000").await;

    let (status, _) = get_from(&writer, &route, "[::ffff:127.0.0.1]:50000").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "an IPv4-mapped loopback peer reads the index"
    );
    assert_eq!(
        get_from(&writer, &route, "[::ffff:192.0.2.10]:50000").await,
        unknown,
        "an IPv4-mapped peer that is not loopback gets an unknown route"
    );
    for header in [
        ("x-forwarded-for", "127.0.0.1"),
        ("forwarded", "for=127.0.0.1"),
        ("x-real-ip", "127.0.0.1"),
    ] {
        assert_eq!(
            send_with_headers(&writer, Method::GET, &route, "192.0.2.10:50000", &[header]).await,
            unknown,
            "the header {header:?} does not make a remote peer loopback"
        );
    }

    writer.cleanup().await;
}

/// A loopback peer, as `ratatoskr-sites` is.
const SITES: &str = "127.0.0.1:50000";

/// The code of the error envelope `body`.
fn code_of(body: &[u8]) -> Value {
    let envelope: Value = serde_json::from_slice(body).expect("an error envelope");
    envelope["code"].clone()
}

#[tokio::test]
async fn owner_parameter_serves_only_a_connection_of_that_owner() {
    let writer = Writer::new().await;
    let connection = writer.vault(&[("Home.md", HOME)]).await;
    let route = format!("/internal/connections/{connection}/files");

    let (status, _) = get_from(&writer, &format!("{route}?owner={OWNER}"), SITES).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the owner of the connection reads the index"
    );

    let missing = Uuid::from_u128(0x0192_0000_0000_7000_8000_0000_0000_0dff);
    let missing = format!("/internal/connections/{missing}/files");
    let not_found = get_from(&writer, &format!("{missing}?owner={OWNER}"), SITES).await;
    assert_eq!(not_found.0, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&not_found.1), "notes.connection.not_found");
    assert_eq!(
        get_from(&writer, &format!("{route}?owner={OTHER_OWNER}"), SITES).await,
        not_found,
        "a connection of another owner answers exactly as a missing one"
    );

    writer.cleanup().await;
}

#[tokio::test]
async fn malformed_query_of_the_index_route_is_refused() {
    let writer = Writer::new().await;
    let connection = writer.vault(&[("Home.md", HOME)]).await;
    let route = format!("/internal/connections/{connection}/files");

    for query in [
        String::new(),
        "owner=".to_owned(),
        "owner=somebody".to_owned(),
        format!("owner={OWNER}&owner={OWNER}"),
        format!("owner={OWNER}&owner={OTHER_OWNER}"),
        "user=1".to_owned(),
        format!("owner={OWNER}&revision=1"),
    ] {
        let (status, body) = get_from(&writer, &format!("{route}?{query}"), SITES).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        assert_eq!(code_of(&body), "notes.request.invalid", "{query}");
    }
    let (status, body) = get_from(&writer, &route, SITES).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "no query");
    assert_eq!(code_of(&body), "notes.request.invalid", "no query");
    assert_eq!(
        get_from(
            &writer,
            &format!("{route}?owner=somebody"),
            "192.0.2.10:50000"
        )
        .await,
        get_from(&writer, "/internal/unknown", "192.0.2.10:50000").await,
        "a remote peer gets an unknown route, also with a malformed query"
    );

    writer.cleanup().await;
}

/// Sites publishes every note of a publication in the mode `all` that does not say `publish: false`.
/// A note whose frontmatter cannot be read could say it.
#[tokio::test]
async fn a_note_with_an_unreadable_frontmatter_is_not_public() {
    let writer = Writer::new().await;
    let deep = format!(
        "---\npublish: true\na:\n  {}x\n---\n# Deep\n",
        "- ".repeat(20_000)
    );
    let mut large = String::from("---\npublish: false\n");
    while large.len() < 1_100_000 {
        large.push_str("# a comment of the frontmatter\n");
    }
    large.push_str("---\n# Large\n");
    let connection = writer
        .vault(&[
            (
                "Broken.md",
                b"---\ntitle: [\npublish: false\n---\n# Broken\n",
            ),
            ("Deep.md", deep.as_bytes()),
            ("Large.md", large.as_bytes()),
            ("Latin.md", b"---\npublish: false\n---\n\xe9\n"),
            ("Plain.md", b"# Plain\n"),
        ])
        .await;
    let route = format!("/internal/connections/{connection}/files?owner={OWNER}");
    let (status, body) = get_from(&writer, &route, "127.0.0.1:40000").await;
    assert_eq!(status, StatusCode::OK);
    let answer: Value = serde_json::from_slice(&body).expect("the answer is JSON");
    for path in ["Broken.md", "Deep.md", "Large.md", "Latin.md"] {
        assert_eq!(
            file(&answer, path)["frontmatter"],
            json!({ "publish": false }),
            "{path}"
        );
    }
    assert_eq!(file(&answer, "Plain.md")["frontmatter"], Value::Null);
    assert_eq!(
        file(&answer, "Deep.md")["headings"],
        json!([{ "level": 1, "heading": "Deep" }]),
        "the note is kept"
    );
    writer.cleanup().await;
}

// SPDX-License-Identifier: Apache-2.0

//! When a match reaches a client whose upload is faster than the parse.

use std::time::{Duration, Instant};

use grpc_lol_html::LolHtmlGrpc;
use grpc_lol_html::proto::v1 as pb;
use grpc_lol_html::proto::v1::lol_html_service_client::LolHtmlServiceClient;
use pb::extract_response::Event;

#[path = "support/calls.rs"]
#[allow(dead_code)]
mod calls;
use calls::{chunk_frame, connect_with_window, options_frame, serve};

/// The only match is at the start of a long document that is uploaded
/// before the parse begins. It must not wait for the end of the document.
///
/// That is promised only if the server does not have to wait for the upload,
/// so the client here calls the service without a connection in between: the
/// chunk is right behind the options however slow the machine is.
#[tokio::test]
async fn a_match_does_not_wait_for_the_rest_of_an_uploaded_document() {
    // The rules make the chunk take much longer to parse than the release
    // takes.
    let mut document = b"<h1>Early</h1>".to_vec();
    document.extend(b"<br>".repeat(128 << 10));
    let rule = |id: &str, selector: &str| pb::ExtractRule {
        id: id.to_owned(),
        selector: selector.to_owned(),
        captures: vec![pb::Capture::TagName as i32],
    };
    let slow = if cfg!(debug_assertions) { 40 } else { 255 };
    let mut rules = vec![rule("h1", "h1")];
    rules.extend((0..slow).map(|n| rule(&format!("none-{n}"), &format!("br[data-{n}*='x']"))));
    let options = pb::ExtractOptions {
        rules,
        ..Default::default()
    };

    let mut client = LolHtmlServiceClient::new(LolHtmlGrpc::new().into_service());
    let frames = [options_frame(options), chunk_frame(&document)];
    let mut stream = client
        .extract(tokio_stream::iter(frames))
        .await
        .expect("open the call")
        .into_inner();

    let started = Instant::now();
    let mut matched: Option<Duration> = None;
    let mut finished: Option<Duration> = None;
    while let Some(response) = stream.message().await.expect("the call succeeds") {
        match response.event {
            Some(Event::Element(element)) => {
                assert_eq!(element.rule_id, "h1");
                matched = Some(started.elapsed());
            }
            Some(Event::Finished(_)) => finished = Some(started.elapsed()),
            _ => {}
        }
    }
    let (matched, finished) = (matched.expect("a match"), finished.expect("a result"));
    assert!(
        matched < finished / 2,
        "the match came after {matched:?}, the result after {finished:?}"
    );
}

/// A client that runs many calls on one connection and reads them one after
/// another leaves what the others send unread. Early matches must not add up
/// to what its HTTP/2 library takes for a flood of tiny frames, for which it
/// closes the connection and every call on it.
#[tokio::test]
async fn unread_early_matches_do_not_cost_the_connection() {
    // Small matches make small frames. A match that is large and compresses
    // well makes them too.
    let indented = format!("<h1>{}</h1>", "\n  ".repeat(400));
    for (heading, count) in [("<h1>x</h1>", 1), ("<h1>x</h1>", 8), (&indented, 12)] {
        read_one_after_another(heading, count).await;
    }
}

async fn read_one_after_another(heading: &str, count: usize) {
    // As many as the server runs at once.
    const CALLS: usize = 64;
    let gap = if cfg!(debug_assertions) {
        768 << 10
    } else {
        8 << 20
    } / count;
    let document = heading
        .bytes()
        .chain(b"<b>x</b>".repeat(gap / 8))
        .collect::<Vec<u8>>()
        .repeat(count);
    let options = pb::ExtractOptions {
        rules: vec![pb::ExtractRule {
            id: "h1".to_owned(),
            selector: "h1".to_owned(),
            captures: vec![pb::Capture::TagName as i32, pb::Capture::Text as i32],
        }],
        ..Default::default()
    };

    let service = LolHtmlGrpc::new().with_max_chunk_bytes(16 << 20);
    let addr = serve(service.into_service()).await;
    let client = connect_with_window(addr, 65_535)
        .await
        .accept_compressed(tonic::codec::CompressionEncoding::Zstd);
    let mut streams = Vec::with_capacity(CALLS);
    for _ in 0..CALLS {
        let frames = [options_frame(options.clone()), chunk_frame(&document)];
        let opened = client
            .clone()
            .extract(tokio_stream::iter(frames))
            .await
            .expect("open the call");
        streams.push(opened.into_inner());
    }

    for (call, mut stream) in streams.into_iter().enumerate() {
        let (mut elements, mut finished) = (0, false);
        while let Some(response) = stream
            .message()
            .await
            .unwrap_or_else(|status| panic!("{count} matches, call {call}: {status}"))
        {
            match response.event {
                Some(Event::Element(_)) => elements += 1,
                Some(Event::Finished(_)) => finished = true,
                _ => {}
            }
        }
        assert_eq!((elements, finished), (count, true), "call {call}");
    }
}

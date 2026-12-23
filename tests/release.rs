// SPDX-License-Identifier: Apache-2.0

//! When a match reaches a client whose upload is faster than the parse.

use std::time::{Duration, Instant};

use grpc_lol_html::LolHtmlGrpc;
use grpc_lol_html::proto::v1 as pb;
use pb::extract_response::Event;

#[path = "support/calls.rs"]
#[allow(dead_code)]
mod calls;
use calls::{chunk_frame, connect_with_window, options_frame, serve};

/// The only match is at the start of a long document that is uploaded
/// before the parse begins. It must not wait for the end of the document.
#[tokio::test]
async fn a_match_does_not_wait_for_the_rest_of_an_uploaded_document() {
    // Enough to parse for much longer than the release takes.
    let rest: usize = if cfg!(debug_assertions) {
        4 << 20
    } else {
        64 << 20
    };
    let mut document = b"<h1>Early</h1>".to_vec();
    document.extend(b"<b>x</b>".iter().copied().cycle().take(rest));
    let rule = |id: &str, selector: &str| pb::ExtractRule {
        id: id.to_owned(),
        selector: selector.to_owned(),
        captures: vec![pb::Capture::TagName as i32],
    };
    let options = pb::ExtractOptions {
        rules: vec![rule("h1", "h1"), rule("none", "b.none")],
        ..Default::default()
    };

    let addr = serve(LolHtmlGrpc::new().into_service()).await;
    let mut client = connect_with_window(addr, 1 << 20).await;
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

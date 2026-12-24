// SPDX-License-Identifier: Apache-2.0

//! How large one upload message may be, and which limit refuses one that is
//! larger.

use tonic::{Code, Status};

use grpc_lol_html::LolHtmlGrpc;
use grpc_lol_html::limits::MESSAGE_ALLOWANCE_BYTES;
use grpc_lol_html::proto::v1 as pb;
use grpc_lol_html::rules::{MAX_RULE_ID_BYTES, MAX_RULES, MAX_SELECTOR_BYTES};
use grpc_lol_html::service::DEFAULT_MAX_CHUNK_BYTES;
use pb::extract_response::Event;

#[path = "support/calls.rs"]
#[allow(dead_code)]
mod calls;
use calls::{chunk_frame, connect_with_window, every_anchor, options_frame, serve};

/// Uploads `size` bytes in one chunk; the bytes the server read of them.
async fn upload_at_once(service: LolHtmlGrpc, size: usize) -> Result<u64, Status> {
    let addr = serve(service.into_service()).await;
    let mut client = connect_with_window(addr, 1 << 20).await;
    let frames = [
        options_frame(every_anchor()),
        chunk_frame(&vec![b'x'; size]),
    ];
    let mut stream = client
        .extract(tokio_stream::iter(frames))
        .await?
        .into_inner();
    let mut read = None;
    while let Some(response) = stream.message().await? {
        if let Some(Event::Finished(finished)) = response.event {
            read = Some(finished.bytes_parsed);
        }
    }
    Ok(read.expect("a call that succeeds has a result"))
}

/// The default takes one HTTP/2 window at once and not a byte more.
#[tokio::test]
async fn the_default_cap_is_four_mebibytes() {
    assert_eq!(DEFAULT_MAX_CHUNK_BYTES, 4 << 20);
    let read = upload_at_once(LolHtmlGrpc::new(), 4 << 20).await;
    assert_eq!(read.expect("a chunk as large as the cap"), 4 << 20);
    let refused = upload_at_once(LolHtmlGrpc::new(), (4 << 20) + 1).await;
    assert_eq!(
        refused.expect_err("one byte more").code(),
        Code::InvalidArgument
    );
}

/// tonic enforces its own decoding limit before any handler runs. If that
/// limit sat at or below the server's cap, a chunk over the cap would be
/// refused by the transport with `OutOfRange` and a sentence about decoded
/// message lengths, and the caller would never see the `INVALID_ARGUMENT`
/// that names the limit and says to split the document. Past the allowance the
/// transport refuses it from its length, before it is buffered.
#[tokio::test]
async fn a_chunk_over_the_cap_is_refused_by_the_server_and_a_huge_one_by_the_transport() {
    const CAP: usize = 2 << 20;
    let limited = || LolHtmlGrpc::new().with_max_chunk_bytes(CAP);

    // The message is a few bytes longer than its chunk.
    for size in [CAP + 1, CAP + MESSAGE_ALLOWANCE_BYTES - 16] {
        let refused = upload_at_once(limited(), size)
            .await
            .expect_err("a chunk over the cap");
        assert_eq!(refused.code(), Code::InvalidArgument, "{size}: {refused:?}");
        assert!(
            refused
                .message()
                .contains(&format!("exceeds the {CAP} byte limit"))
                && refused.message().contains("smaller chunks"),
            "the error should say what to do: {}",
            refused.message()
        );
    }

    let refused = upload_at_once(limited(), CAP + MESSAGE_ALLOWANCE_BYTES + 1)
        .await
        .expect_err("a message over the transport's limit");
    assert_eq!(refused.code(), Code::OutOfRange, "{refused:?}");
}

/// A small cap is for chunks. The largest rule set the server takes still
/// fits the options frame.
#[tokio::test]
async fn the_largest_rule_set_fits_a_small_cap() {
    let rules = (0..MAX_RULES).map(|n| {
        let id = format!("{n:0>MAX_RULE_ID_BYTES$}");
        let name = "a".repeat(MAX_SELECTOR_BYTES - 1);
        pb::ExtractRule {
            id,
            selector: format!(".{name}"),
            captures: vec![pb::Capture::TagName as i32],
        }
    });
    let options = pb::ExtractOptions {
        rules: rules.collect(),
        ..Default::default()
    };
    let service = LolHtmlGrpc::new().with_max_chunk_bytes(1024);
    let addr = serve(service.into_service()).await;
    let mut client = connect_with_window(addr, 1 << 20).await;
    let frames = [options_frame(options), chunk_frame(b"<p>x</p>")];
    let mut stream = client
        .extract(tokio_stream::iter(frames))
        .await
        .expect("the options are read")
        .into_inner();
    let mut finished = false;
    while let Some(response) = stream.message().await.expect("the call succeeds") {
        finished |= matches!(response.event, Some(Event::Finished(_)));
    }
    assert!(finished);
}

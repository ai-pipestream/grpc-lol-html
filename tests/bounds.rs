// SPDX-License-Identifier: Apache-2.0

//! What a client can make the server hold without a slot: nothing. A unary
//! call has a slot of its own while its message arrives, and an ended
//! `Extract` call keeps its slot until its output is taken or freed.

use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use http_body::Frame;
use tonic::body::Body;
use tonic::codegen::{Bytes, Service, http};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};

use grpc_lol_html::LolHtmlGrpc;
use grpc_lol_html::limits::UNARY_MESSAGE_LIMIT;
use grpc_lol_html::proto::v1 as pb;

#[path = "support/calls.rs"]
#[allow(dead_code)]
mod calls;
use calls::{chunk_frame, connect_with_window, options_frame, serve};

/// The start of a request, whose rest never comes.
struct Unfinished(Option<Bytes>);

impl http_body::Body for Unfinished {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.0.take().map_or(Poll::Pending, |bytes| {
            Poll::Ready(Some(Ok(Frame::data(bytes))))
        })
    }
}

/// Calls `method` with a message that announces `size` bytes and stops one
/// byte short of them; the status of the call.
async fn unfinished(mut channel: Channel, method: &str, size: usize) -> Status {
    let mut message = vec![0];
    message.extend_from_slice(&u32::try_from(size).unwrap().to_be_bytes());
    message.resize(5 + size - 1, 0);
    let request = http::Request::post(format!("http://server/lolhtml.v1.LolHtmlService/{method}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(Body::new(Unfinished(Some(message.into()))))
        .unwrap();
    std::future::poll_fn(|cx| channel.poll_ready(cx))
        .await
        .expect("ready");
    let response = channel.call(request).await.expect("a response");
    Status::from_header_map(response.headers()).expect("the call was refused")
}

#[tokio::test]
async fn unfinished_unary_calls_are_counted_and_end() {
    const CAP: usize = 2;
    let idle = Duration::from_secs(1);
    let service = LolHtmlGrpc::new()
        .with_max_concurrent_streams(CAP)
        .with_idle_timeout(idle);
    let addr = serve(service.into_service()).await;
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("connect");

    for method in ["ValidateSelectors", "GetServiceInfo"] {
        let started = Instant::now();
        let calls: Vec<_> = (0..CAP + 3)
            .map(|_| tokio::spawn(unfinished(channel.clone(), method, 1 << 20)))
            .collect();
        let mut codes = Vec::new();
        for call in calls {
            codes.push(call.await.expect("no panic").code());
        }
        let count = |code| codes.iter().filter(|&&c| c == code).count();
        assert_eq!(count(Code::ResourceExhausted), 3, "{method}: {codes:?}");
        assert_eq!(count(Code::DeadlineExceeded), CAP, "{method}: {codes:?}");
        assert!(started.elapsed() >= idle && started.elapsed() < 30 * idle);
    }

    // A message no rule set can need is refused from its length.
    let refused = unfinished(channel, "ValidateSelectors", UNARY_MESSAGE_LIMIT + 1).await;
    assert_eq!(refused.code(), Code::OutOfRange, "{refused:?}");

    // The slots are free again, and those of `Extract` were never touched.
    let mut client = connect_with_window(addr, 1 << 20).await;
    client
        .validate_selectors(pb::ValidateSelectorsRequest::default())
        .await
        .expect("a call that sends its message");
}

/// A client that reads only once its upload is done, and is cut off in the
/// middle of a large event, still gets to the end of its upload and then to
/// the end of the call.
#[tokio::test]
async fn an_upload_goes_on_after_its_output_was_freed() {
    let service = LolHtmlGrpc::new()
        .with_outbound_buffer_bytes(64 * 1024)
        .with_send_timeout(Duration::from_millis(500));
    let addr = serve(service.into_service()).await;
    let mut client = connect_with_window(addr, 64 * 1024).await;
    let (sender, frames) = tokio::sync::mpsc::channel(1);
    let upload = tokio::spawn(async move {
        let [options, chunk] = one_text(256 * 1024);
        sender.send(options).await.expect("the options");
        for _ in 0..60 {
            sender.send(chunk.clone()).await.expect("the call takes it");
        }
    });
    let mut events = client
        .extract(tokio_stream::wrappers::ReceiverStream::new(frames))
        .await
        .expect("the call")
        .into_inner();
    tokio::time::timeout(Duration::from_secs(60), upload)
        .await
        .expect("the rest of the upload is read")
        .expect("no panic");
    let ended = tokio::time::timeout(Duration::from_secs(10), async {
        while events.message().await?.is_some() {}
        Ok::<_, Status>(())
    });
    ended
        .await
        .expect("the call ends")
        .expect_err("and not as OK");
}

/// A document with one text node of `size` bytes, and options that ask for
/// it.
fn one_text(size: usize) -> [pb::ExtractRequest; 2] {
    let options = pb::ExtractOptions {
        rules: vec![pb::ExtractRule {
            id: "p".to_owned(),
            selector: "p".to_owned(),
            captures: vec![pb::Capture::Text as i32],
        }],
        ..Default::default()
    };
    let document = format!("<p>{}</p>", "x".repeat(size));
    [options_frame(options), chunk_frame(document.as_bytes())]
}

/// A call whose output nobody reads holds its slot for as long as the server
/// holds the output. When the send timeout has passed, both are free, and the
/// client that comes back is told.
#[tokio::test]
async fn an_unread_result_keeps_its_slot_until_it_is_freed() {
    const TEXT: usize = 256 * 1024;
    let service = LolHtmlGrpc::new()
        .with_max_concurrent_streams(1)
        .with_send_timeout(Duration::from_millis(500));
    let addr = serve(service.into_service()).await;
    // Room for a quarter of the text.
    let mut client = connect_with_window(addr, 64 * 1024).await;
    let mut unread = client
        .extract(tokio_stream::iter(one_text(TEXT)))
        .await
        .expect("the first call")
        .into_inner();

    // The parse is over long before this.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut other = connect_with_window(addr, 1 << 20).await;
    let refused = other
        .extract(tokio_stream::iter(one_text(10)))
        .await
        .expect_err("the only slot still holds a result");
    assert_eq!(refused.code(), Code::ResourceExhausted);

    let started = Instant::now();
    let mut next = loop {
        match other.extract(tokio_stream::iter(one_text(TEXT))).await {
            Ok(response) => break response.into_inner(),
            Err(status) => assert_eq!(status.code(), Code::ResourceExhausted),
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the slot is freed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let mut texts = 0;
    while let Some(response) = next.message().await.expect("a client that reads") {
        if let Some(pb::extract_response::Event::Text(text)) = response.event {
            texts += text.text.len();
        }
    }
    assert_eq!(texts, TEXT);

    let ended = loop {
        match unread.message().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("a result that was thrown away must not end as OK"),
            Err(status) => break status,
        }
    };
    // The trailers say RESOURCE_EXHAUSTED, but the client has a part of the
    // text, and tonic reports that it breaks off before it looks at them.
    assert_eq!(ended.code(), Code::Internal, "{ended:?}");
    assert!(ended.message().contains("Unexpected EOF"), "{ended:?}");
}

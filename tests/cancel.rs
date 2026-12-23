// SPDX-License-Identifier: Apache-2.0

//! A client that cancels a live call gives its stream slot back at once.
//!
//! A cancelled call is not a client that stopped reading: the server must not
//! wait out the send or the idle timeout for it, or a burst of cancelled calls
//! would lock everybody else out for a minute. Each test here leaves both
//! timeouts at a minute and gives the slot far less than that to come back.
//! Only one stream is allowed, so the next call shows whether it did.

use std::net::SocketAddr;
use std::sync::{Mutex, Once};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status, Streaming};

use grpc_lol_html::LolHtmlGrpc;
use grpc_lol_html::proto::v1 as pb;

#[path = "support/calls.rs"]
mod calls;
use calls::{anchors, chunk_frame, connect_with_window, every_anchor, options_frame, serve};

const TIMEOUT: Duration = Duration::from_secs(60);

/// Far below [`TIMEOUT`], and far above what a busy machine needs to notice a
/// cancelled call.
const AT_ONCE: Duration = Duration::from_secs(10);

/// What the server logged, for every test of this binary.
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct LogWriter;

impl std::io::Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A server with one stream slot and `buffer` bytes of room for events.
async fn one_slot_server(buffer: usize) -> SocketAddr {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(|| LogWriter)
            .init();
    });
    serve(
        LolHtmlGrpc::new()
            .with_max_concurrent_streams(1)
            .with_outbound_buffer_bytes(buffer)
            .with_idle_timeout(TIMEOUT)
            .with_send_timeout(TIMEOUT)
            .into_service(),
    )
    .await
}

/// A call whose client reads nothing. Dropping it cancels the call.
struct OpenCall {
    upload: Option<mpsc::Sender<pb::ExtractRequest>>,
    responses: Streaming<pb::ExtractResponse>,
}

/// Open a call and upload `document` in one chunk, leaving the upload open.
async fn open_call(addr: SocketAddr, options: pb::ExtractOptions, document: &[u8]) -> OpenCall {
    // A small window, so that a client that does not read holds the server
    // up after kilobytes.
    let mut client = connect_with_window(addr, 64 * 1024).await;
    let (upload, frames) = mpsc::channel(2);
    upload.send(options_frame(options)).await.unwrap();
    upload.send(chunk_frame(document)).await.unwrap();
    let responses = client
        .extract(ReceiverStream::new(frames))
        .await
        .expect("the call opens")
        .into_inner();
    OpenCall {
        upload: Some(upload),
        responses,
    }
}

/// Run a call of one element to its end.
async fn small_call(addr: SocketAddr) -> Result<(), Status> {
    let mut client = connect_with_window(addr, 1 << 20).await;
    let frames = vec![options_frame(every_anchor()), chunk_frame(b"<a x=\"1\">")];
    let mut events = client
        .extract(tokio_stream::iter(frames))
        .await?
        .into_inner();
    let mut last = None;
    while let Some(event) = events.message().await? {
        last = event.event;
    }
    assert!(matches!(
        last,
        Some(pb::extract_response::Event::Finished(_))
    ));
    Ok(())
}

async fn assert_slot_is_taken(addr: SocketAddr) {
    let refused = small_call(addr).await.expect_err("the only slot is taken");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
}

async fn assert_slot_comes_back(addr: SocketAddr) {
    let cancelled = Instant::now();
    while let Err(status) = small_call(addr).await {
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            cancelled.elapsed() < AT_ONCE,
            "the slot is still taken {:?} after the cancel",
            cancelled.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let log = String::from_utf8(LOG.lock().unwrap().clone()).unwrap();
    assert!(log.contains("extract"), "the server's log is captured");
    assert!(!log.contains("client stopped reading"), "{log}");
}

/// The upload is open and the server waits for its next chunk.
#[tokio::test]
async fn a_cancelled_call_frees_its_slot_at_once() {
    let addr = one_slot_server(64 << 20).await;
    let call = open_call(addr, every_anchor(), &anchors(1 << 20)).await;
    assert_slot_is_taken(addr).await;

    drop(call);

    assert_slot_comes_back(addr).await;
}

/// The upload is complete and the parse is done; its events wait for a client
/// that does not read them.
#[tokio::test]
async fn a_cancelled_call_frees_its_slot_while_its_result_waits() {
    let addr = one_slot_server(64 << 20).await;
    let mut call = open_call(addr, every_anchor(), &anchors(256 * 1024)).await;
    call.upload = None;
    // Long enough for the parse of a small document to end. If it has not,
    // the test cancels an earlier state, which must give the slot back too.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_slot_is_taken(addr).await;

    drop(call);

    assert_slot_comes_back(addr).await;
}

/// The parse waits for room in the outbound buffer, on a blocking thread.
#[tokio::test]
async fn a_blocked_handler_sees_the_cancel() {
    // The document's events are hundreds of times the buffer and the client's
    // window, so the parse cannot end before the client reads.
    let addr = one_slot_server(4 * 1024).await;
    let mut call = open_call(addr, every_anchor(), &anchors(1 << 20)).await;
    assert!(call.responses.message().await.unwrap().is_some());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_slot_is_taken(addr).await;

    drop(call);

    assert_slot_comes_back(addr).await;
}

/// A parse that matches nothing emits nothing, so no failed send can tell it
/// that the client is gone. The slot comes back once the chunk is parsed.
#[tokio::test]
async fn a_cancelled_call_with_no_matches_frees_its_slot_when_the_chunk_ends() {
    let addr = one_slot_server(64 << 20).await;
    let mut options = every_anchor();
    options.rules[0].selector = "video".to_owned();
    let call = open_call(addr, options, &anchors(8 << 20)).await;
    assert_slot_is_taken(addr).await;

    drop(call);

    assert_slot_comes_back(addr).await;
}

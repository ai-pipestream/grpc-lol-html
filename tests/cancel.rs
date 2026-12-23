// SPDX-License-Identifier: Apache-2.0

//! A client that cancels a live call gives its stream slot back at once.
//!
//! A cancelled call is not a client that stopped reading: the server must not
//! wait out the send or the idle timeout for it, or a burst of cancelled calls
//! would lock everybody else out for a minute. Each test here leaves both
//! timeouts at a minute and gives the slot far less than that to come back.
//! Only one stream is allowed, so the next call shows whether it did.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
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

/// What the server logs once a parse is done and its result is queued.
const FINISHED: &str = "stream finished";

/// What one test's server logged.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn contains(&self, text: &str) -> bool {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .contains(text)
    }
}

/// A server with one stream slot, on the runtime of the test that started it.
struct OneSlotServer {
    addr: SocketAddr,
    log: Log,
    /// Tests run on one thread each, and so does everything that logs in the
    /// server of one, so each test reads its own log only.
    _logging: tracing::subscriber::DefaultGuard,
}

/// A server with one stream slot and `buffer` bytes of room for events.
async fn one_slot_server(buffer: usize) -> OneSlotServer {
    let log = Log::default();
    let writer = log.clone();
    let logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let addr = serve(
        LolHtmlGrpc::new()
            .with_max_concurrent_streams(1)
            .with_outbound_buffer_bytes(buffer)
            .with_idle_timeout(TIMEOUT)
            .with_send_timeout(TIMEOUT)
            .into_service(),
    )
    .await;
    OneSlotServer {
        addr,
        log,
        _logging: logging,
    }
}

/// A call its test reads as far as it wants to. Dropping it cancels the call.
struct OpenCall {
    upload: Option<mpsc::Sender<pb::ExtractRequest>>,
    responses: Streaming<pb::ExtractResponse>,
}

impl OpenCall {
    /// Read up to the first match. The events before it say that the call
    /// started, which the server sends before it has a document.
    async fn read_a_match(&mut self) {
        loop {
            let event = self.responses.message().await.unwrap().expect("a match");
            if let Some(pb::extract_response::Event::Element(_)) = event.event {
                return;
            }
        }
    }
}

/// Open a call and upload `document` in one chunk, leaving the upload open.
async fn open_call(
    server: &OneSlotServer,
    options: pb::ExtractOptions,
    document: &[u8],
) -> OpenCall {
    // A small window, so that a client that does not read holds the server
    // up after kilobytes.
    let mut client = connect_with_window(server.addr, 64 * 1024).await;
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

async fn assert_slot_is_taken(server: &OneSlotServer) {
    let refused = small_call(server.addr)
        .await
        .expect_err("the only slot is taken");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
}

async fn assert_slot_comes_back(server: &OneSlotServer) {
    let cancelled = Instant::now();
    while let Err(status) = small_call(server.addr).await {
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            cancelled.elapsed() < AT_ONCE,
            "the slot is still taken {:?} after the cancel",
            cancelled.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // The small call that got the slot has just logged this.
    assert!(server.log.contains(FINISHED), "the log is captured");
    assert!(!server.log.contains("client stopped reading"));
}

/// The upload is open and the server waits for its next chunk.
#[tokio::test]
async fn a_cancelled_call_frees_its_slot_at_once() {
    let server = one_slot_server(64 << 20).await;
    let mut call = open_call(&server, every_anchor(), b"<a x=\"1\">").await;
    // One event is far less than a batch, so the server sends it only when it
    // has parsed the chunk and turns to wait for the next one.
    call.read_a_match().await;
    assert_slot_is_taken(&server).await;

    drop(call);

    assert_slot_comes_back(&server).await;
}

/// The upload is complete and the parse is done; its events wait for a client
/// that does not read them.
#[tokio::test]
async fn a_cancelled_call_frees_its_slot_while_its_result_waits() {
    let server = one_slot_server(64 << 20).await;
    // Megabytes of events, with a client that takes kilobytes.
    let mut call = open_call(&server, every_anchor(), &anchors(256 * 1024)).await;
    call.upload = None;
    let uploaded = Instant::now();
    while !server.log.contains(FINISHED) {
        assert!(uploaded.elapsed() < TIMEOUT, "the parse never finished");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_slot_is_taken(&server).await;

    drop(call);

    assert_slot_comes_back(&server).await;
}

/// The parse waits for room in the outbound buffer, on a blocking thread.
#[tokio::test]
async fn a_blocked_handler_sees_the_cancel() {
    // The document's events are far more than the buffer and the client's window
    // hold, so the parse cannot end before the client reads.
    let server = one_slot_server(4 * 1024).await;
    let mut call = open_call(&server, every_anchor(), &anchors(1 << 20)).await;
    call.read_a_match().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_slot_is_taken(&server).await;

    drop(call);

    assert_slot_comes_back(&server).await;
}

/// A parse that matches nothing more emits nothing more, so no failed send
/// can tell it that the client is gone. The slot comes back once the chunk is
/// parsed.
#[tokio::test]
async fn a_cancelled_call_with_no_more_matches_frees_its_slot_when_the_chunk_ends() {
    let server = one_slot_server(64 << 20).await;
    let mut options = every_anchor();
    options.rules[0].selector = "video".to_owned();
    // One match with more in it than the server batches, so that its event goes
    // out while the chunk is being parsed, and then a megabyte without a match.
    let mut document = format!(r#"<video x="{}"></video>"#, "y".repeat(40 * 1024)).into_bytes();
    document.extend(b"<a x=\"1\"></a>".repeat(80_000));
    let mut call = open_call(&server, options, &document).await;
    call.read_a_match().await;

    drop(call);

    assert_slot_comes_back(&server).await;
}

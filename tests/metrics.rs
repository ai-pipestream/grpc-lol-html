// SPDX-License-Identifier: Apache-2.0

//! What the server counts: every call that gets a slot once as started and
//! once by how it ended, and a call refused at the cap only as that.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status, Streaming};

use grpc_lol_html::LolHtmlGrpc;
use grpc_lol_html::metrics::{Metrics, Snapshot};
use grpc_lol_html::proto::v1 as pb;

#[path = "support/calls.rs"]
mod calls;
use calls::{anchors, chunk_frame, connect_with_window, every_anchor, options_frame, serve};

const SHORT: Duration = Duration::from_millis(300);
const LONG: Duration = Duration::from_secs(60);

/// A server of its own for one call, and that call.
struct Counted {
    metrics: Arc<Metrics>,
    addr: std::net::SocketAddr,
    /// Dropped to end the upload.
    upload: Option<mpsc::Sender<pb::ExtractRequest>>,
    response: Option<Result<Streaming<pb::ExtractResponse>, Status>>,
}

impl Counted {
    /// Send `frames` and leave the upload open.
    async fn call(service: LolHtmlGrpc, frames: Vec<pb::ExtractRequest>) -> Self {
        let metrics = Arc::new(Metrics::default());
        let addr = serve(service.with_metrics(Arc::clone(&metrics)).into_service()).await;
        let mut client = connect_with_window(addr, 64 * 1024).await;
        let (upload, requests) = mpsc::channel(8);
        for frame in frames {
            upload.send(frame).await.unwrap();
        }
        let response = client.extract(ReceiverStream::new(requests)).await;
        Self {
            metrics,
            addr,
            upload: Some(upload),
            response: Some(response.map(tonic::Response::into_inner)),
        }
    }

    /// Read to the end, which is the last event or a status.
    async fn read(&mut self) -> Result<Option<pb::extract_response::Event>, Status> {
        let mut events = self.response.take().expect("read once")?;
        let mut last = None;
        while let Some(response) = events.message().await? {
            last = response.event;
        }
        Ok(last)
    }

    /// The counters, once the server is done with every call it started.
    async fn counted(&self) -> Snapshot {
        let started = Instant::now();
        loop {
            let now = self.metrics.snapshot();
            let ended = now.streams_finished
                + now.streams_errored
                + now.streams_failed
                + now.streams_abandoned;
            if now.streams_started > 0 && now.streams_started == ended {
                return now;
            }
            assert!(started.elapsed() < Duration::from_secs(20), "{now:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

fn service() -> LolHtmlGrpc {
    LolHtmlGrpc::new()
        .with_idle_timeout(LONG)
        .with_upload_timeout(LONG)
        .with_send_timeout(LONG)
}

fn one_started() -> Snapshot {
    Snapshot {
        streams_started: 1,
        ..Snapshot::default()
    }
}

/// Options whose text is held until a node is whole.
fn text_of_anchors(memory: u64, graceful_bail_out: bool) -> pb::ExtractOptions {
    let mut options = every_anchor();
    options.rules[0].captures.push(pb::Capture::Text as i32);
    options.limits = Some(pb::MemoryLimits {
        max_bytes: memory,
        graceful_bail_out,
        preallocated_buffer_bytes: 0,
    });
    options
}

#[tokio::test]
async fn a_finished_call_counts_its_bytes_events_and_text() {
    let mut options = text_of_anchors(1 << 20, false);
    options.rules[0].captures.push(pb::Capture::EndTag as i32);
    let mut call = Counted::call(
        service(),
        vec![
            options_frame(options),
            chunk_frame(b"<a x=\"1\">hell"),
            chunk_frame(b"o</a><a>"),
        ],
    )
    .await;
    call.upload = None;
    let last = call.read().await.unwrap();
    assert!(matches!(
        last,
        Some(pb::extract_response::Event::Finished(_))
    ));
    let counted = call.counted().await;
    let held = counted.text_held_peak_bytes;
    // The five letters, and the match state the server keeps beside them.
    assert!((5..200).contains(&held), "{held}");
    assert_eq!(
        counted,
        Snapshot {
            streams_finished: 1,
            bytes_parsed: 21,
            // Two elements, one end tag and one text.
            events_out: 4,
            text_held_peak_bytes: held,
            ..one_started()
        }
    );
}

/// The same overrun ends as an error or as a cut-off result, as the caller
/// asked.
#[tokio::test]
async fn a_call_past_its_memory_limit_is_an_error_or_a_bail_out() {
    for graceful in [false, true] {
        let mut call = Counted::call(
            service(),
            vec![
                options_frame(text_of_anchors(20_000, graceful)),
                chunk_frame(b"<a>"),
                chunk_frame(&[b'x'; 30_000]),
            ],
        )
        .await;
        call.upload = None;
        call.read().await.unwrap();
        let counted = call.counted().await;
        assert_eq!(
            (
                counted.streams_finished,
                counted.bail_outs,
                counted.streams_errored
            ),
            if graceful { (1, 1, 0) } else { (0, 0, 1) }
        );
        assert_eq!((counted.streams_failed, counted.streams_abandoned), (0, 0));
        assert_eq!(counted.bytes_parsed, 3, "the refused chunk is not counted");
        assert!(counted.text_held_peak_bytes <= 20_000);
    }
}

#[tokio::test]
async fn a_call_ended_with_a_status_counts_why() {
    let options = || options_frame(every_anchor());
    let mut bad_selector = every_anchor();
    bad_selector.rules[0].selector = "a[".to_owned();
    let failed = Snapshot {
        streams_failed: 1,
        ..one_started()
    };
    let idle = Snapshot {
        streams_idle_timeout: 1,
        ..failed
    };
    let quick_to_tire = || service().with_idle_timeout(SHORT);
    for (name, service, frames, code, expected) in [
        (
            "no options",
            quick_to_tire(),
            vec![],
            Code::DeadlineExceeded,
            idle,
        ),
        (
            "nothing after the options",
            quick_to_tire(),
            vec![options()],
            Code::DeadlineExceeded,
            idle,
        ),
        (
            "no options, and the upload has less time than a silence",
            service().with_upload_timeout(SHORT),
            vec![],
            Code::DeadlineExceeded,
            Snapshot {
                streams_upload_timeout: 1,
                ..failed
            },
        ),
        (
            "an upload that goes on",
            service().with_upload_timeout(SHORT),
            vec![options()],
            Code::DeadlineExceeded,
            Snapshot {
                streams_upload_timeout: 1,
                ..failed
            },
        ),
        (
            "a chunk first",
            service(),
            vec![chunk_frame(b"x")],
            Code::InvalidArgument,
            failed,
        ),
        (
            "a selector that does not compile",
            service(),
            vec![options_frame(bad_selector)],
            Code::InvalidArgument,
            failed,
        ),
        (
            "options twice",
            service(),
            vec![options(), options()],
            Code::InvalidArgument,
            failed,
        ),
        (
            "a chunk over the cap",
            service().with_max_chunk_bytes(10),
            vec![options(), chunk_frame(&[b'x'; 11])],
            Code::InvalidArgument,
            failed,
        ),
    ] {
        let mut call = Counted::call(service, frames).await;
        let status = call.read().await.expect_err(name);
        assert_eq!(status.code(), code, "{name}: {status:?}");
        assert_eq!(call.counted().await, expected, "{name}");
    }
}

/// Whether the parse is still running then, or done with its result waiting.
#[tokio::test]
async fn a_client_that_does_not_read_is_counted_as_that() {
    for buffer in [4 * 1024, 64 << 20] {
        let mut call = Counted::call(
            service()
                .with_send_timeout(SHORT)
                .with_outbound_buffer_bytes(buffer),
            vec![
                options_frame(every_anchor()),
                chunk_frame(&anchors(1 << 20)),
            ],
        )
        .await;
        call.upload = None;
        let counted = call.counted().await;
        assert_eq!(
            Snapshot {
                bytes_parsed: 0,
                events_out: 0,
                text_held_peak_bytes: 0,
                ..counted
            },
            Snapshot {
                streams_failed: 1,
                streams_not_reading: 1,
                ..one_started()
            },
            "{buffer}"
        );
        assert!(counted.events_out > 0);
        assert!(call.read().await.is_err());
    }
}

/// While it uploads, while its parse waits for it, and with its result ready.
#[tokio::test]
async fn a_client_that_hangs_up_is_no_failure() {
    for (buffer, document, done) in [
        (64 << 20, &b"<a>"[..], false),
        (4 * 1024, &anchors(1 << 20), false),
        (64 << 20, &anchors(1 << 20), true),
    ] {
        let mut call = Counted::call(
            service().with_outbound_buffer_bytes(buffer),
            vec![options_frame(every_anchor()), chunk_frame(document)],
        )
        .await;
        if done {
            call.upload = None;
        }
        let started = Instant::now();
        while done && call.metrics.snapshot().bytes_parsed == 0 {
            assert!(started.elapsed() < Duration::from_secs(20));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(SHORT).await;
        (call.response, call.upload) = (None, None);
        let counted = call.counted().await;
        assert_eq!(counted.streams_abandoned, 1, "{counted:?}");
        assert_eq!(counted.streams_failed + counted.streams_finished, 0);
    }
}

/// Before its options, a client that hangs up and one that closes its upload
/// look the same to the handler.
#[test]
fn a_client_that_hangs_up_before_its_options_is_no_failure() {
    #[derive(Debug, Clone, Copy)]
    enum Client {
        CancelsItsCall,
        LosesItsConnection,
        ClosesItsUpload,
    }
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    };
    let server = runtime();
    for client in [
        Client::CancelsItsCall,
        Client::LosesItsConnection,
        Client::ClosesItsUpload,
    ] {
        let metrics = Arc::new(Metrics::default());
        let addr = server.block_on(serve(
            service().with_metrics(Arc::clone(&metrics)).into_service(),
        ));
        let counted = |done: fn(&Snapshot) -> bool| {
            let started = Instant::now();
            loop {
                let now = metrics.snapshot();
                if done(&now) {
                    return now;
                }
                assert!(started.elapsed() < Duration::from_secs(20), "{client:?}");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        // The connection lives in this runtime and goes with it.
        let mut home = Some(runtime());
        let (upload, requests) = mpsc::channel(1);
        let call = home.as_ref().unwrap().spawn(async move {
            let mut client = connect_with_window(addr, 64 * 1024).await;
            let answer = client.extract(ReceiverStream::new(requests)).await;
            (client, answer)
        });
        counted(|now| now.streams_started == 1);
        std::thread::sleep(SHORT);
        let mut expected = one_started();
        match client {
            Client::CancelsItsCall => {
                call.abort();
                expected.streams_abandoned = 1;
            }
            Client::LosesItsConnection => {
                home = None;
                expected.streams_abandoned = 1;
            }
            Client::ClosesItsUpload => {
                drop(upload);
                let (_client, answer) = home.as_ref().unwrap().block_on(call).unwrap();
                let status = answer.expect_err("no options came");
                assert_eq!(status.code(), Code::InvalidArgument);
                expected.streams_failed = 1;
            }
        }
        let ended = counted(|now| now.streams_failed + now.streams_abandoned > 0);
        assert_eq!(ended, expected, "{client:?}");
        drop(home);
    }
}

#[tokio::test]
async fn a_call_refused_at_the_cap_counts_only_as_that() {
    let mut first = Counted::call(
        service().with_max_concurrent_streams(1),
        vec![options_frame(every_anchor())],
    )
    .await;
    let mut client = connect_with_window(first.addr, 64 * 1024).await;
    let refused = client
        .extract(tokio_stream::iter(vec![options_frame(every_anchor())]))
        .await
        .expect_err("the only slot is taken");
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(
        first.metrics.snapshot(),
        Snapshot {
            streams_rejected_at_cap: 1,
            ..one_started()
        }
    );
    first.upload = None;
    first.read().await.unwrap();
    assert_eq!(first.counted().await.streams_finished, 1);
}

/// The shipped binary logs the line at the configured interval, more than
/// once.
#[test]
fn the_server_logs_the_counters() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_grpc-lol-html"))
        .env("GRPC_LOL_HTML_ADDR", "127.0.0.1:0")
        .env("GRPC_LOL_HTML_METRICS_INTERVAL_SECS", "1")
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn the server binary");
    let output = child.stdout.take().expect("the server's output");
    let started = Instant::now();
    // Read beside the test, so that a silent server fails it and does not
    // hang it.
    let (found, reported) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        BufReader::new(output)
            .lines()
            .map(|line| line.expect("read the log"))
            .filter(|line| line.contains("metrics streams_started=0 "))
            .take(2)
            .for_each(|_| found.send(()).expect("the test waits"));
    });
    let lines = (0..2)
        .filter(|_| reported.recv_timeout(Duration::from_secs(20)).is_ok())
        .count();
    let elapsed = started.elapsed();
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(lines, 2);
    reader.join().expect("the log's reader");
    assert!(elapsed >= Duration::from_secs(1), "{elapsed:?}");
}

/// The shipped binary with a log that nobody reads. The pipe is full from the
/// start: a thread fills it and is stuck in the write until the reader is
/// dropped.
async fn server_with_an_unread_log() -> (std::process::Child, std::net::SocketAddr, impl Drop) {
    let (reader, writer) = std::io::pipe().expect("a pipe");
    let mut filler = writer.try_clone().expect("a second writer");
    std::thread::spawn(move || std::io::Write::write_all(&mut filler, &vec![b'\n'; 4 << 20]));
    tokio::time::sleep(SHORT).await;

    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free port");
    let child = Command::new(env!("CARGO_BIN_EXE_grpc-lol-html"))
        .env("GRPC_LOL_HTML_ADDR", addr.to_string())
        .env("GRPC_LOL_HTML_METRICS_INTERVAL_SECS", "1")
        .env("RUST_LOG", "info")
        .stdout(writer)
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn the server binary");
    while tokio::net::TcpStream::connect(addr).await.is_err() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (child, addr, std::os::fd::OwnedFd::from(reader))
}

/// `calls` calls, one after the other. How many events each had at least.
async fn events_of_calls(addr: std::net::SocketAddr, calls: usize) -> Result<usize, Status> {
    let mut client = connect_with_window(addr, 64 * 1024).await;
    let mut least = usize::MAX;
    for _ in 0..calls {
        let frames = vec![options_frame(every_anchor()), chunk_frame(&anchors(1))];
        let mut events = client
            .extract(tokio_stream::iter(frames))
            .await?
            .into_inner();
        let mut seen = 0;
        while events.message().await?.is_some() {
            seen += 1;
        }
        least = least.min(seen);
    }
    Ok(least)
}

/// Whoever reads the log may stop. The server neither waits for them nor lets a
/// call wait.
#[tokio::test]
async fn a_log_that_nobody_reads_holds_up_no_call() {
    let (mut child, addr, reader) = server_with_an_unread_log().await;
    // Past the first line with the counters.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let seen = tokio::time::timeout(Duration::from_secs(20), events_of_calls(addr, 1)).await;
    let _ = child.kill();
    let _ = child.wait();
    drop(reader);
    let seen = seen.expect("the call must not wait for the log");
    assert!(seen.expect("the call is served") > 1);
}

/// Nor does it keep a server from stopping, also with as many lines waiting as
/// it lets wait: each call logs one.
#[tokio::test]
async fn a_log_that_nobody_reads_does_not_keep_the_server_from_stopping() {
    let (mut child, addr, reader) = server_with_an_unread_log().await;
    let seen = tokio::time::timeout(LONG, events_of_calls(addr, 1100)).await;
    // The shell's own `kill`: not every machine has the program.
    let asked = Command::new("sh")
        .args(["-c", &format!("kill {}", child.id())])
        .status();
    let mut ended = None;
    for _ in 0..200 {
        ended = child.try_wait().expect("the server's state");
        if ended.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    drop(reader);
    assert!(seen.expect("in time").expect("the calls are served") > 1);
    assert!(asked.expect("the shell runs").success());
    let ended = ended.expect("the server stops within ten seconds");
    assert!(ended.success(), "{ended:?}");
}

// SPDX-License-Identifier: Apache-2.0

use super::*;

use tokio_stream::StreamExt;

fn text(body: &str) -> pb::ExtractResponse {
    pb::ExtractResponse {
        event: Some(pb::extract_response::Event::Text(pb::TextNode {
            rule_id: "r".to_owned(),
            text: body.to_owned(),
            ..Default::default()
        })),
    }
}

/// What `event` is charged against the bound.
fn charge(event: &pb::ExtractResponse) -> usize {
    cost(event, event.encoded_len())
}

fn finished() -> pb::extract_response::Event {
    pb::extract_response::Event::Finished(pb::ExtractFinished::default())
}

fn body(item: Option<Item>) -> String {
    match item {
        Some(Ok(pb::ExtractResponse {
            event: Some(pb::extract_response::Event::Text(node)),
        })) => node.text,
        other => panic!("expected a text event, got {other:?}"),
    }
}

/// Events come out in the order they went in, and the stream ends right
/// after the terminal event rather than waiting for its producers.
#[tokio::test]
async fn events_come_out_in_order_and_the_stream_ends_after_the_result() {
    let (tx, mut rx) = channel(1 << 20);
    tx.send_blocking(text("one"), Duration::from_secs(1))
        .unwrap();
    tx.send_blocking(text("two"), Duration::from_secs(1))
        .unwrap();
    assert!(tx.push(finished()));

    assert_eq!(body(rx.next().await), "one");
    assert_eq!(body(rx.next().await), "two");
    assert!(matches!(
        rx.next().await,
        Some(Ok(pb::ExtractResponse {
            event: Some(pb::extract_response::Event::Finished(_))
        }))
    ));
    assert!(rx.next().await.is_none(), "nothing follows the result");
    assert!(
        !tx.push(finished()),
        "a second result is refused rather than queued"
    );
}

/// Handler events reach the stream in released batches, never one at a
/// time as they are queued: a stream that could see every event the
/// moment it lands would chase the parse and send a frame per event.
#[tokio::test]
async fn events_wait_for_a_release_rather_than_trickling_out() {
    let (tx, mut rx) = channel(1 << 20);
    tx.send_blocking(text("held"), Duration::from_secs(1))
        .unwrap();

    let early = tokio::time::timeout(Duration::from_millis(50), rx.next()).await;
    assert!(early.is_err(), "an unreleased event must not come out yet");

    tx.flush();
    assert_eq!(body(rx.next().await), "held");

    // A full batch releases itself without a flush.
    let filler = "z".repeat(RELEASE_BYTES);
    tx.send_blocking(text(&filler), Duration::from_secs(1))
        .unwrap();
    assert_eq!(body(rx.next().await), filler);
}

/// A full queue holds the producer until the stream takes something.
#[tokio::test]
async fn a_full_queue_holds_the_producer_until_the_stream_takes_an_event() {
    let event = text("x");
    let (tx, mut rx) = channel(charge(&event));
    tx.send_blocking(event.clone(), Duration::from_secs(5))
        .unwrap();

    let shared = Arc::clone(&tx.shared);
    let producer = std::thread::spawn({
        let event = event.clone();
        move || tx.send_blocking(event, Duration::from_secs(5))
    });
    while !shared.lock().producer_waiting {
        assert!(!producer.is_finished(), "the queue has no room for it");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // It keeps waiting, not just until its first look at the queue.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!producer.is_finished(), "nothing has made room yet");
    assert_eq!(shared.lock().queued, charge(&event));

    assert_eq!(body(rx.next().await), "x");
    // Only reachable once the second send found room.
    assert_eq!(body(rx.next().await), "x");
    let sent = tokio::task::spawn_blocking(move || producer.join().unwrap())
        .await
        .unwrap();
    assert_eq!(sent, Ok(()));
}

/// An abort frees what the stream has taken but not handed over as well
/// as what is still queued, so nothing is left for a client that may
/// never read again.
#[tokio::test]
async fn an_abort_frees_a_batch_the_stream_has_already_taken() {
    let (tx, mut rx) = channel(1 << 20);
    for _ in 0..10 {
        tx.send_blocking(text("taken"), Duration::from_secs(1))
            .unwrap();
    }
    tx.flush();
    assert_eq!(body(rx.next().await), "taken");
    assert!(tx.queued_bytes() > 0, "the rest of the batch is still held");

    tx.abort(Status::resource_exhausted("not reading"));
    assert_eq!(tx.queued_bytes(), 0);
    let status = rx.next().await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
}

/// Nobody reading means the wait gives up, and says how much was waiting.
#[test]
fn a_producer_facing_a_stream_nobody_reads_gives_up_after_the_timeout() {
    let event = text("x");
    let (tx, _rx) = channel(charge(&event));
    tx.send_blocking(event.clone(), Duration::from_secs(5))
        .unwrap();

    let started = Instant::now();
    let err = tx
        .send_blocking(event.clone(), Duration::from_millis(100))
        .unwrap_err();
    assert_eq!(
        err,
        SendError::Stalled {
            queued_bytes: charge(&event)
        }
    );
    assert!(started.elapsed() >= Duration::from_millis(100));
}

/// The wait allows for the last event taken to be read at the slowest
/// rate a client is held to, so a large event the client is still reading
/// is not mistaken for a client that has stopped.
///
/// The reading time counts from when the event is handed over, so the clock
/// starts right before that. A clock started on the thread that waits would
/// miss however long that thread took to get going.
#[tokio::test]
async fn a_large_event_in_flight_extends_the_wait_by_its_reading_time() {
    let large = text(&"l".repeat(16 * 1024));
    let timeout = Duration::from_millis(50);
    let reading = Duration::from_nanos(reading_nanos(large.encoded_len() as u64));
    assert!(reading >= Duration::from_millis(250));

    let (tx, mut rx) = channel(charge(&large));
    tx.send_blocking(large, Duration::from_secs(5)).unwrap();
    tx.flush();
    let started = Instant::now();
    assert_eq!(body(rx.next().await).len(), 16 * 1024);

    // The stream has handed the large event over and takes nothing more,
    // as it would while the client reads it.
    let small = text("s");
    let sent = tokio::task::spawn_blocking(move || tx.send_blocking(small, timeout))
        .await
        .unwrap();
    let waited = started.elapsed();
    assert!(matches!(sent, Err(SendError::Stalled { .. })));
    assert!(waited >= reading + timeout, "gave up after {waited:?}");

    let (tx, mut rx) = channel(1 << 20);
    tx.send_blocking(text(&"l".repeat(16 * 1024)), Duration::from_secs(5))
        .unwrap();
    assert!(tx.push(finished()));
    let started = Instant::now();
    assert_eq!(body(rx.next().await).len(), 16 * 1024);
    assert_eq!(tx.delivered(timeout).await, Delivery::Stalled);
    let waited = started.elapsed();
    assert!(waited >= reading + timeout, "gave up after {waited:?}");
}

/// A client that goes away releases a waiting producer at once rather
/// than after the timeout.
#[tokio::test]
async fn dropping_the_stream_releases_a_waiting_producer() {
    let event = text("x");
    let (tx, rx) = channel(charge(&event));
    tx.send_blocking(event.clone(), Duration::from_secs(5))
        .unwrap();

    let producer = std::thread::spawn(move || {
        let started = Instant::now();
        let result = tx.send_blocking(event, Duration::from_secs(30));
        (result, started.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(rx);

    let (result, waited) = tokio::task::spawn_blocking(move || producer.join().unwrap())
        .await
        .unwrap();
    assert_eq!(result, Err(SendError::Closed));
    assert!(waited < Duration::from_secs(10), "waited {waited:?}");
}

/// An abort throws the backlog away and the status is the next thing out.
#[tokio::test]
async fn an_abort_discards_the_backlog_and_ends_with_its_status() {
    let (tx, mut rx) = channel(1 << 20);
    for _ in 0..100 {
        tx.send_blocking(text("queued"), Duration::from_secs(1))
            .unwrap();
    }
    assert!(tx.queued_bytes() > 0);

    tx.abort(Status::resource_exhausted("not reading"));
    assert_eq!(tx.queued_bytes(), 0, "the backlog is freed immediately");

    let status = rx.next().await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(rx.next().await.is_none());
}

/// A failure that is already queued survives a later abort, because it is
/// the more specific explanation.
#[tokio::test]
async fn an_abort_keeps_a_failure_that_was_already_queued() {
    let (tx, mut rx) = channel(1 << 20);
    tx.send_blocking(text("queued"), Duration::from_secs(1))
        .unwrap();
    tx.fail(Status::deadline_exceeded("idle"));
    tx.abort(Status::resource_exhausted("not reading"));

    let status = rx.next().await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
}

#[tokio::test]
async fn an_abort_keeps_an_in_band_error_that_was_already_queued() {
    let (tx, mut rx) = channel(1 << 20);
    tx.send_blocking(text("queued"), Duration::from_secs(1))
        .unwrap();
    tx.push(pb::extract_response::Event::Error(
        pb::StreamError::default(),
    ));
    tx.abort(Status::resource_exhausted("not reading"));

    assert!(matches!(
        rx.next().await,
        Some(Ok(pb::ExtractResponse {
            event: Some(pb::extract_response::Event::Error(_)),
        }))
    ));
    assert!(rx.next().await.is_none());
}

#[tokio::test]
async fn an_abort_replaces_a_finished_whose_events_it_discards() {
    let (tx, mut rx) = channel(1 << 20);
    tx.send_blocking(text("queued"), Duration::from_secs(1))
        .unwrap();
    tx.push(finished());
    tx.abort(Status::resource_exhausted("not reading"));

    let status = rx.next().await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
}

/// One event bigger than the whole queue still goes out, alone.
#[tokio::test]
async fn an_event_larger_than_the_queue_goes_through_on_its_own() {
    let (tx, mut rx) = channel(64);
    let big = "y".repeat(4096);
    tx.send_blocking(text(&big), Duration::from_secs(1))
        .unwrap();
    tx.flush();
    assert_eq!(body(rx.next().await), big);
}

/// Producers that all leave without a result end the stream with an
/// error, never with the OK status of an empty success.
#[tokio::test]
async fn losing_every_producer_without_a_result_is_an_error() {
    let (tx, mut rx) = channel(1 << 20);
    let handler = tx.clone();
    handler
        .send_blocking(text("partial"), Duration::from_secs(1))
        .unwrap();
    drop(handler);
    drop(tx);

    assert_eq!(body(rx.next().await), "partial");
    let status = rx.next().await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::Internal);
    assert!(rx.next().await.is_none());
}

/// Delivery is reported once the stream takes the result, and a stream
/// nobody reads is given up on after the timeout.
#[tokio::test]
async fn delivery_waits_for_the_result_and_gives_up_without_progress() {
    let (tx, mut rx) = channel(1 << 20);
    tx.send_blocking(text("one"), Duration::from_secs(1))
        .unwrap();
    assert!(tx.push(finished()));

    let started = std::time::Instant::now();
    assert_eq!(
        tx.delivered(Duration::from_millis(100)).await,
        Delivery::Stalled
    );
    assert!(started.elapsed() >= Duration::from_millis(100));

    let reader = tokio::spawn(async move { while rx.next().await.is_some() {} });
    assert_eq!(
        tx.delivered(Duration::from_secs(5)).await,
        Delivery::Delivered
    );
    reader.await.unwrap();
}

/// A stream that goes away while the driver waits ends the wait.
#[tokio::test]
async fn delivery_ends_when_the_stream_goes_away() {
    let (tx, rx) = channel(1 << 20);
    assert!(tx.push(finished()));
    let dropper = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(rx);
    });
    assert_eq!(tx.delivered(Duration::from_secs(30)).await, Delivery::Gone);
    dropper.await.unwrap();
}

/// Small events are charged for what they hold in memory, not only for
/// their few encoded bytes.
#[test]
fn a_tiny_event_is_charged_more_than_its_encoded_size() {
    let element = pb::ExtractResponse {
        event: Some(pb::extract_response::Event::Element(pb::ElementMatched {
            rule_id: "a".to_owned(),
            tag_name: "a".to_owned(),
            attributes: vec![pb::Attribute {
                name: "x".to_owned(),
                value: "1".to_owned(),
                ..Default::default()
            }],
            ..Default::default()
        })),
    };
    assert!(charge(&element) > 4 * element.encoded_len());
}

/// An abort leaves the queue to the body it is about to cut, which may be
/// polling the stream at that moment.
#[tokio::test]
async fn an_aborted_stream_waits_to_be_cut() {
    let (outbound, mut stream) = channel(1 << 20);
    outbound.source().attach(Weak::new());
    assert_eq!(outbound.send_blocking(text("lost"), Duration::ZERO), Ok(()));
    outbound.flush();
    outbound.abort(Status::resource_exhausted("not reading"));
    drop(outbound);
    let next = tokio::time::timeout(Duration::from_millis(20), stream.next()).await;
    assert!(next.is_err(), "neither an event nor an end of its own");
}

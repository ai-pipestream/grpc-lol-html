// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::Weak;

use http_body::Body as _;
use tonic::Code;

use super::*;
use crate::outbound::Delivery;

/// Bytes that show, through the `Weak`, whether anything still holds them.
struct Owned(Arc<Vec<u8>>);

impl AsRef<[u8]> for Owned {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

fn tracked(length: usize) -> (Bytes, Weak<Vec<u8>>) {
    let bytes: Arc<Vec<u8>> = Arc::new((0..length).map(|n| (n % 251) as u8).collect());
    let alive = Arc::downgrade(&bytes);
    (Bytes::from_owner(Owned(bytes)), alive)
}

/// What tonic would encode: these frames, and then nothing for ever.
struct Encoded(VecDeque<Frame<Bytes>>);

impl http_body::Body for Encoded {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.0
            .pop_front()
            .map_or(Poll::Pending, |frame| Poll::Ready(Some(Ok(frame))))
    }
}

fn held(frames: impl IntoIterator<Item = Frame<Bytes>>) -> (Arc<Held>, HeldBody) {
    Held::new(Body::new(Encoded(frames.into_iter().collect())), None, None)
}

async fn next(body: &mut HeldBody) -> Option<Frame<Bytes>> {
    let frame = std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx));
    tokio::time::timeout(Duration::from_secs(20), frame)
        .await
        .expect("a frame or the end, in time")
        .map(|frame| frame.expect("a frame"))
}

fn code(frame: Option<Frame<Bytes>>) -> Code {
    let trailers = frame.expect("a frame").into_trailers().expect("trailers");
    Status::from_header_map(&trailers).expect("a status").code()
}

fn error_event() -> pb::ExtractResponse {
    pb::ExtractResponse {
        event: Some(pb::extract_response::Event::Error(pb::StreamError {
            message: "malformed".to_owned(),
            ..Default::default()
        })),
    }
}

/// The pieces add up to what was encoded, and none of them keeps the
/// encoder's buffer.
#[tokio::test]
async fn a_large_message_goes_out_in_pieces() {
    let length = 5 * PIECE_BYTES / 2;
    let (large, alive) = tracked(length);
    let expected = large.clone();
    let (small, _) = tracked(100);
    let end = trailers(&Status::ok("")).expect("trailers");
    let (held, mut body) = held([
        Frame::data(small.clone()),
        Frame::data(large),
        Frame::trailers(end),
    ]);

    let first = next(&mut body).await.and_then(|f| f.into_data().ok());
    assert_eq!(first, Some(small));
    let mut pieces = Vec::new();
    for _ in 0..3 {
        let piece = next(&mut body).await.and_then(|f| f.into_data().ok());
        pieces.push(piece.expect("a piece"));
    }
    assert!(pieces.iter().all(|piece| piece.len() <= PIECE_BYTES));
    assert_eq!(pieces.concat(), expected);
    drop(expected);
    assert!(alive.upgrade().is_none(), "the pieces are copies");
    assert!(!body.is_end_stream());
    assert_eq!(code(next(&mut body).await), Code::Ok);
    assert!(body.is_end_stream());
    held.cut(None, &Status::internal("too late"));
    assert!(next(&mut body).await.is_none(), "the trailers were the end");
}

/// A cut frees what waits at once, though nobody polls the body, and the
/// client that comes back learns why.
#[tokio::test]
async fn a_cut_frees_what_the_client_has_not_taken() {
    let (large, alive) = tracked(3 * PIECE_BYTES);
    let (behind, behind_alive) = tracked(10);
    let (held, mut body) = held([Frame::data(large), Frame::data(behind)]);
    assert!(next(&mut body).await.is_some());
    assert!(alive.upgrade().is_some());

    held.cut(Some(&error_event()), &Status::resource_exhausted("gone"));
    assert!(alive.upgrade().is_none());
    assert!(behind_alive.upgrade().is_none());
    held.cut(None, &Status::internal("only the first counts"));
    // Part of a message is out, so the event must not follow it.
    assert_eq!(code(next(&mut body).await), Code::ResourceExhausted);
    assert!(next(&mut body).await.is_none());
}

/// Between two messages an in-band failure can still be sent.
#[tokio::test]
async fn a_cut_between_messages_sends_the_failure() {
    let (small, _) = tracked(10);
    let (held, mut body) = held([Frame::data(small)]);
    assert!(next(&mut body).await.is_some());
    let waiting = tokio::spawn(async move {
        let message = next(&mut body).await.and_then(|f| f.into_data().ok());
        (message, code(next(&mut body).await))
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    held.cut(Some(&error_event()), &Status::resource_exhausted("gone"));
    let (message, code) = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the waiting task is woken")
        .expect("no panic");
    let message = message.expect("the event");
    let length = u32::try_from(message.len() - 5).unwrap().to_be_bytes();
    assert_eq!(message[..5], [&[0], &length[..]].concat());
    assert_eq!(
        pb::ExtractResponse::decode(&message[5..]).expect("a message"),
        error_event()
    );
    assert_eq!(code, Code::Ok);
}

/// Every piece the client takes starts the wait again; a client that takes
/// none for the timeout is given up, and one that leaves ends the wait.
#[tokio::test]
async fn settling_waits_for_a_client_that_reads() {
    let timeout = Duration::from_millis(500);
    // Longer than the timeout alone, shorter than it with the time to read a
    // piece, and the four together are longer than that.
    let pause = timeout + PIECE_READING_TIME / 4;
    let status = Status::resource_exhausted("not reading");
    let (large, alive) = tracked(5 * PIECE_BYTES);
    let (response, mut body) = held([Frame::data(large)]);
    let settling = tokio::spawn({
        let status = status.clone();
        async move { response.settle(timeout, &status).await }
    });
    for _ in 0..4 {
        assert!(next(&mut body).await.is_some_and(|frame| frame.is_data()));
        tokio::time::sleep(pause).await;
        assert!(alive.upgrade().is_some(), "slow, not gone");
    }
    tokio::time::timeout(Duration::from_secs(20), settling)
        .await
        .expect("a client that stops is given up")
        .expect("settle");
    assert!(alive.upgrade().is_none());
    assert_eq!(code(next(&mut body).await), Code::ResourceExhausted);

    let (response, body) = held([]);
    let settling =
        tokio::spawn(async move { response.settle(Duration::from_secs(60), &status).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(body);
    tokio::time::timeout(Duration::from_secs(5), settling)
        .await
        .expect("the wait ends with the client")
        .expect("settle");
}

/// tonic compresses into a buffer as large as the message was before, so even
/// a frame of a few bytes must not go out as a slice of it.
#[tokio::test]
async fn a_small_piece_does_not_keep_a_large_buffer() {
    let (buffer, alive) = tracked(3 * PIECE_BYTES);
    let compressed = buffer.slice(..100);
    drop(buffer);
    let (_held, mut body) = held([Frame::data(compressed)]);
    let piece = next(&mut body).await.and_then(|f| f.into_data().ok());
    assert_eq!(piece.as_ref().map(Bytes::len), Some(100));
    assert!(alive.upgrade().is_none(), "the piece is a copy");
}

/// Nothing follows the headers of a refused call, and the body says so before
/// it is polled.
#[tokio::test]
async fn an_empty_response_ends_with_its_headers() {
    let (_held, body) = Held::new(Body::empty(), None, None);
    assert!(body.is_end_stream());
    let (held, body) = held([]);
    assert!(!body.is_end_stream(), "what waits is not over");
    held.cut(None, &Status::resource_exhausted("gone"));
    assert!(!body.is_end_stream(), "the trailers are still to come");
}

/// The slot is free by the time the client can know that the response is
/// over, and as soon as the response is given up.
#[tokio::test]
async fn the_slot_goes_back_with_the_response() {
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let slot = || Some(Arc::clone(&slots).try_acquire_owned().expect("free"));
    let frames = |frames: Vec<Frame<Bytes>>| Body::new(Encoded(frames.into()));
    let end = trailers(&Status::ok("")).expect("trailers");

    let (small, _) = tracked(10);
    let response = vec![Frame::data(small), Frame::trailers(end)];
    let (_held, mut body) = Held::new(frames(response), None, slot());
    assert!(next(&mut body).await.is_some());
    assert_eq!(slots.available_permits(), 0);
    assert_eq!(code(next(&mut body).await), Code::Ok);
    assert_eq!(slots.available_permits(), 1);

    let (held, body) = Held::new(frames(vec![]), None, slot());
    held.cut(None, &Status::resource_exhausted("gone"));
    assert_eq!(slots.available_permits(), 1);
    drop(body);

    let (_held, body) = Held::new(frames(vec![]), None, slot());
    drop(body);
    assert_eq!(slots.available_permits(), 1);
}

/// A result is delivered when the last of it is with the transport, not when
/// it is encoded, and every piece on the way there is progress.
#[tokio::test]
async fn a_result_is_delivered_with_its_last_piece() {
    let timeout = Duration::from_millis(400);
    let (outbound, _stream) = crate::outbound::channel(1 << 20);
    let (large, _) = tracked(PIECE_BYTES + 1);
    let end = trailers(&Status::ok("")).expect("trailers");
    let encoded = Encoded([Frame::data(large), Frame::trailers(end)].into());
    let (_held, mut body) = Held::new(Body::new(encoded), Some(outbound.source()), None);
    assert!(next(&mut body).await.is_some());
    assert!(next(&mut body).await.is_some());
    let early = tokio::time::timeout(timeout / 4, outbound.delivered(timeout)).await;
    assert!(early.is_err(), "the trailers are still here");
    assert_eq!(code(next(&mut body).await), Code::Ok);
    assert_eq!(outbound.delivered(timeout).await, Delivery::Delivered);

    let (outbound, _stream) = crate::outbound::channel(1 << 20);
    let encoded = (0..4).map(|_| Frame::data(tracked(1).0)).collect();
    let source = Some(outbound.source());
    let (_held, mut body) = Held::new(Body::new(Encoded(encoded)), source, None);
    let waiting = tokio::spawn(async move { outbound.delivered(timeout).await });
    for _ in 0..4 {
        tokio::time::sleep(timeout / 2).await;
        assert!(next(&mut body).await.is_some());
        assert!(!waiting.is_finished(), "slow, not gone");
    }
    let given_up = tokio::time::timeout(Duration::from_secs(20), waiting).await;
    assert_eq!(
        given_up.expect("in time").expect("no panic"),
        Delivery::Stalled
    );
}

/// The status the call failed with outlives an abort, also when the encoder
/// has taken it already.
#[tokio::test]
async fn an_abort_keeps_a_status_the_encoder_has_taken() {
    let (outbound, mut stream) = crate::outbound::channel(1 << 20);
    let encoded = Body::new(Encoded(VecDeque::new()));
    let (_held, mut body) = Held::new(encoded, Some(outbound.source()), None);
    outbound.fail(Status::invalid_argument("why"));
    let taken = tokio_stream::StreamExt::next(&mut stream).await;
    assert!(taken.is_some_and(|item| item.is_err()));
    outbound.abort(Status::resource_exhausted("not reading"));
    assert_eq!(code(next(&mut body).await), Code::InvalidArgument);
}

/// The transport polls the body on one thread while the call is given up on
/// another. Whichever comes first, the client gets the status the call failed
/// with, and never another one of the server's making.
#[test]
fn an_abort_while_the_body_is_polled_keeps_the_status() {
    for round in 0..3000 {
        let (outbound, stream) = crate::outbound::channel(1 << 20);
        let encoder = tonic::codec::EncodeBody::new_server(
            tonic_prost::ProstEncoder::<pb::ExtractResponse>::default(),
            stream,
            None,
            tonic::codec::SingleMessageCompressionOverride::default(),
            None,
        );
        let (_held, mut body) = Held::new(Body::new(encoder), Some(outbound.source()), None);
        assert!(outbound.push(pb::extract_response::Event::Text(pb::TextNode::default())));
        // Every other call has failed on its own before it is given up.
        let failed = round % 2 == 0;
        if failed {
            outbound.fail(Status::invalid_argument("why"));
        }
        let start = std::sync::Barrier::new(2);
        let trailers = std::thread::scope(|threads| {
            threads.spawn(|| {
                start.wait();
                // A little later each time, to meet every step of the poll.
                for _ in 0..round / 4 {
                    std::hint::spin_loop();
                }
                outbound.abort(Status::resource_exhausted("not reading"));
            });
            start.wait();
            let mut cx = Context::from_waker(Waker::noop());
            loop {
                match Pin::new(&mut body).poll_frame(&mut cx) {
                    Poll::Ready(Some(Ok(frame))) if frame.is_trailers() => break frame,
                    Poll::Ready(Some(Ok(_))) => {}
                    Poll::Ready(other) => panic!("no trailers: {other:?}"),
                    Poll::Pending => std::thread::yield_now(),
                }
            }
        });
        let expected = if failed {
            Code::InvalidArgument
        } else {
            Code::ResourceExhausted
        };
        assert_eq!(code(Some(trailers)), expected, "round {round}");
    }
}

// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::Weak;

use http_body::Body as _;
use tonic::Code;

use super::*;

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
    Held::new(Body::new(Encoded(frames.into_iter().collect())), None)
}

async fn next(body: &mut HeldBody) -> Option<Frame<Bytes>> {
    std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx))
        .await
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
    let timeout = Duration::from_millis(400);
    let status = Status::resource_exhausted("not reading");
    let (large, alive) = tracked(5 * PIECE_BYTES);
    let (response, mut body) = held([Frame::data(large)]);
    let settling = tokio::spawn({
        let status = status.clone();
        async move { response.settle(timeout, &status).await }
    });
    for _ in 0..4 {
        assert!(next(&mut body).await.is_some_and(|frame| frame.is_data()));
        tokio::time::sleep(timeout / 2).await;
        assert!(alive.upgrade().is_some(), "slow, not gone");
    }
    settling.await.expect("settle");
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

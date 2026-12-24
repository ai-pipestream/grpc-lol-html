// SPDX-License-Identifier: Apache-2.0

//! The body of a response, so held that it can be taken back.
//!
//! tonic encodes a response message whole, and hyper hands the encoded bytes
//! to HTTP/2 whole as soon as the client has room for the first of them. What
//! the client does not read then waits there, where nothing can reach it: a
//! text node of megabytes stays in memory for as long as the client keeps the
//! stream open, long after its call has ended and given its slot back.
//!
//! So a response goes to HTTP/2 through a [`HeldBody`], a piece of at most
//! [`PIECE_BYTES`] at a time. hyper takes one ahead and passes it on only when
//! the client has room for it. The rest waits here, where [`Held::cut`] frees
//! it.

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use http_body::Frame;
use prost::Message;
use tokio::sync::{Notify, OwnedSemaphorePermit};
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::Bytes;
use tonic::codegen::http::HeaderMap;

use crate::outbound::{MIN_READ_RATE, Source};
use crate::proto::v1 as pb;

/// The most that goes to HTTP/2 at once. About two of these wait there, or in
/// hyper, for a client that has no room.
pub const PIECE_BYTES: usize = 64 * 1024;

/// How long a client reading at [`MIN_READ_RATE`] takes for one piece.
const PIECE_READING_TIME: Duration =
    Duration::from_millis(PIECE_BYTES as u64 * 1000 / MIN_READ_RATE);

/// One response that is on its way, shared by its [`HeldBody`] and by whoever
/// may give up on its client.
pub struct Held {
    state: Mutex<State>,
    /// Signalled when a piece goes out and when the response is over.
    progress: Notify,
    /// The call's events, for an `Extract` response.
    source: Option<Source>,
}

struct State {
    /// What tonic encodes, until the response is cut.
    body: Option<Body>,
    /// What is left of the encoded messages being passed on.
    rest: Bytes,
    /// The call's slot, if it is given back with the response.
    slot: Option<OwnedSemaphorePermit>,
    /// What a cut response still has to say.
    ending: Option<Ending>,
    /// Everything was handed over, or the response is gone.
    over: bool,
    /// The task that waits for the next frame.
    waker: Option<Waker>,
}

/// How a cut response ends.
struct Ending {
    /// One last encoded message.
    message: Option<Bytes>,
    trailers: Result<HeaderMap, Status>,
}

impl Held {
    /// Hold `body`. `source` is where its messages come from, if it is the
    /// response of an `Extract` call. `slot` is given back once the response
    /// is over or cut, before the client can see that it is.
    #[must_use]
    pub fn new(
        body: Body,
        source: Option<Source>,
        slot: Option<OwnedSemaphorePermit>,
    ) -> (Arc<Self>, HeldBody) {
        let held = Arc::new(Self {
            state: Mutex::new(State {
                body: Some(body),
                rest: Bytes::new(),
                slot,
                ending: None,
                over: false,
                waker: None,
            }),
            progress: Notify::new(),
            source,
        });
        if let Some(source) = &held.source {
            source.attach(Arc::downgrade(&held));
        }
        (Arc::clone(&held), HeldBody { held })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Free everything the client has not taken, and end the response with
    /// `failure`, an in-band `error` event, or else with `status`.
    ///
    /// The event is left out when the client has part of a message: what
    /// follows would be read as the rest of it. Does nothing to a response
    /// that is over.
    pub fn cut(&self, failure: Option<&pb::ExtractResponse>, status: &Status) {
        let mut state = self.lock();
        if state.over || state.ending.is_some() {
            return;
        }
        let partial = !state.rest.is_empty();
        let message = failure.filter(|_| !partial).map(frame);
        let trailers = if message.is_some() {
            trailers(&Status::ok(""))
        } else {
            trailers(status)
        };
        state.ending = Some(Ending { message, trailers });
        let discarded = (state.body.take(), std::mem::take(&mut state.rest));
        let slot = state.slot.take();
        let waker = state.waker.take();
        drop(state);

        // Outside the lock: this can be megabytes, and dropping the body drops
        // the event stream in it.
        drop(discarded);
        drop(slot);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Wait until the client has taken the response or is gone. Once it has
    /// taken nothing for `timeout`, counted from when it could have read the
    /// last piece at [`MIN_READ_RATE`], cut the response with `status`.
    pub async fn settle(&self, timeout: Duration, status: &Status) {
        let timeout = timeout + PIECE_READING_TIME;
        loop {
            // Registered before the state is read, so that nothing sent in
            // between is lost.
            let progress = self.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            if self.lock().over {
                return;
            }
            if tokio::time::timeout(timeout, progress).await.is_err() {
                self.cut(None, status);
                return;
            }
        }
    }

    /// The response is over: its last frame went out, or its body is gone.
    fn end(&self, mut state: MutexGuard<'_, State>, delivered: bool) {
        let first = !std::mem::replace(&mut state.over, true);
        let discarded = (state.body.take(), std::mem::take(&mut state.rest));
        let slot = state.slot.take();
        drop(state);
        drop(discarded);
        drop(slot);
        if first {
            if let Some(source) = &self.source {
                if delivered {
                    source.delivered();
                } else {
                    source.closed();
                }
            }
            self.progress.notify_waiters();
        }
    }
}

/// The body hyper sends.
pub struct HeldBody {
    held: Arc<Held>,
}

impl http_body::Body for HeldBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let held = &self.held;
        let mut state = held.lock();
        if state.over {
            return Poll::Ready(None);
        }
        if let Some(ending) = &mut state.ending {
            if let Some(message) = ending.message.take() {
                return Poll::Ready(Some(Ok(Frame::data(message))));
            }
            let trailers =
                std::mem::replace(&mut ending.trailers, Ok(HeaderMap::new())).map(Frame::trailers);
            held.end(state, true);
            return Poll::Ready(Some(trailers));
        }
        if state.rest.is_empty() {
            let Some(body) = &mut state.body else {
                return Poll::Ready(None);
            };
            match Pin::new(body).poll_frame(cx) {
                Poll::Pending => {
                    state.waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Ready(None) => {
                    held.end(state, true);
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(status))) => {
                    held.end(state, false);
                    return Poll::Ready(Some(Err(status)));
                }
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => state.rest = data,
                    // The trailers, which are the last of it.
                    Err(frame) => {
                        held.end(state, true);
                        return Poll::Ready(Some(Ok(frame)));
                    }
                },
            }
        }
        let size = state.rest.len().min(PIECE_BYTES);
        // A copy, because a slice keeps the whole buffer it was encoded in.
        // That can be megabytes for a slice of a few bytes: tonic makes the
        // buffer as large as the message before compression.
        let piece = Bytes::copy_from_slice(&state.rest.split_to(size));
        drop(state);
        if let Some(source) = &held.source {
            source.took(size as u64);
        }
        held.progress.notify_waiters();
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    /// A refused call has a status in its headers and nothing after them, and
    /// clients take it for a broken one unless the headers end the stream.
    fn is_end_stream(&self) -> bool {
        let state = self.held.lock();
        state.over
            || state.ending.is_none()
                && state.rest.is_empty()
                && state
                    .body
                    .as_ref()
                    .is_some_and(http_body::Body::is_end_stream)
    }
}

impl Drop for HeldBody {
    fn drop(&mut self) {
        self.held.end(self.held.lock(), false);
    }
}

/// A message as gRPC frames it, without compression, which a message may
/// always go without.
fn frame(message: &pb::ExtractResponse) -> Bytes {
    let encoded = message.encode_to_vec();
    let mut frame = Vec::with_capacity(5 + encoded.len());
    frame.push(0);
    frame.extend_from_slice(
        &u32::try_from(encoded.len())
            .expect("an error event is small")
            .to_be_bytes(),
    );
    frame.extend_from_slice(&encoded);
    frame.into()
}

fn trailers(status: &Status) -> Result<HeaderMap, Status> {
    let mut trailers = HeaderMap::new();
    status.add_header(&mut trailers)?;
    Ok(trailers)
}

#[cfg(test)]
mod tests;

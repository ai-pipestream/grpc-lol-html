// SPDX-License-Identifier: Apache-2.0

//! When the driver hands queued events to the response stream.
//!
//! A full batch releases itself (see [`crate::outbound`]). A page with a few
//! matches never fills one, so the driver also releases what is queued
//! whenever it is about to wait for the upload, and, while the parse runs,
//! on a clock. Without the clock a client that uploads faster than the
//! server parses would see its first match only after the last byte was
//! parsed.

use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;
use tonic::{Status, Streaming};

use crate::outbound::Outbound;
use crate::proto::v1 as pb;

/// The time between two timed releases.
const RELEASE_AFTER: Duration = Duration::from_millis(20);

/// The bytes of events that make a timed release a DATA frame of its own
/// without harm.
///
/// h2 (0.4.18 onward) closes a connection on which too many frames under 256
/// bytes pile up unread, whichever calls they belong to: some 140 of them
/// with the smallest window. The server cannot see what the client has read,
/// so the clock leaves less than this queued, but for one small release a
/// call (see [`EARLY_CALLS`]). It is four times h2's figure because a
/// response may be compressed.
const FULL_FRAME: usize = 1024;

/// How many calls may run at once for one of them to release its first match
/// however small it is.
///
/// Every call already sends two frames that can be tiny, its `started` and
/// its result. With the smallest window, h2 bears that from as many calls as
/// the server runs at once by default, and one more from about this many.
pub const EARLY_CALLS: usize = 24;

/// The release clock of one call.
pub struct Releases<'a> {
    outbound: &'a Outbound,
    due: Instant,
    /// How many calls run now, this one included.
    running: &'a (dyn Fn() -> usize + Sync),
    /// The call has had its one small release.
    small_sent: bool,
}

impl<'a> Releases<'a> {
    /// Start the clock.
    pub fn new(outbound: &'a Outbound, running: &'a (dyn Fn() -> usize + Sync)) -> Self {
        Self {
            outbound,
            due: Instant::now() + RELEASE_AFTER,
            running,
            small_sent: false,
        }
    }

    /// Release what is queued if that is due and it is enough.
    fn release_if_due(&mut self) {
        let now = Instant::now();
        if now < self.due {
            return;
        }
        let least = if self.small_sent || (self.running)() > EARLY_CALLS {
            FULL_FRAME
        } else {
            0
        };
        let released = self.outbound.flush_at_least(least);
        self.small_sent |= (1..FULL_FRAME).contains(&released);
        self.due = now + RELEASE_AFTER;
    }

    /// Wait for a step of the parse, releasing its events on time.
    ///
    /// # Errors
    ///
    /// Whatever ended `step` instead of a result.
    pub async fn during<T>(&mut self, mut step: JoinHandle<T>) -> Result<T, JoinError> {
        loop {
            // Looked at before the step is, or a run of steps that each end
            // sooner than the release is due would never meet it.
            self.release_if_due();
            tokio::select! {
                biased;
                done = &mut step => return done,
                () = tokio::time::sleep_until(self.due) => {}
            }
        }
    }

    /// The next frame of the upload, first releasing queued events to the
    /// client if that frame is not already here, or `None` once `deadline`
    /// has passed.
    ///
    /// Events are released when the driver is about to wait, not after every
    /// chunk. Released per chunk, a client that uploads small chunks faster
    /// than they are parsed gets one tiny DATA frame each, which h2 takes for
    /// a flood (see [`FULL_FRAME`]).
    pub async fn next_frame(
        &self,
        inbound: &mut Streaming<pb::ExtractRequest>,
        deadline: Instant,
    ) -> Option<Result<Option<pb::ExtractRequest>, Status>> {
        // Checked before a frame that is already here is taken too, or a
        // client sending empty frames as fast as they are read would never
        // meet it.
        if Instant::now() >= deadline {
            return None;
        }
        let mut next = std::pin::pin!(inbound.message());
        if let Poll::Ready(frame) =
            std::future::poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx))).await
        {
            return Some(frame);
        }
        self.outbound.flush();
        tokio::time::timeout_at(deadline, next).await.ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio_stream::StreamExt;

    use crate::outbound::channel;

    fn event(rule_id: &str) -> pb::ExtractResponse {
        pb::ExtractResponse {
            event: Some(pb::extract_response::Event::Text(pb::TextNode {
                rule_id: rule_id.to_owned(),
                ..Default::default()
            })),
        }
    }

    /// The step ends only after the stream has handed over the event the
    /// step queued, so this finishes only if the event is released meanwhile.
    #[tokio::test]
    async fn an_event_is_released_while_the_parse_still_runs() {
        let (outbound, mut stream) = channel(1 << 20);
        let handler = outbound.clone();
        let (seen, wait_until_seen) = std::sync::mpsc::channel();
        let step = tokio::task::spawn_blocking(move || {
            handler
                .send_blocking(event("early"), Duration::from_secs(5))
                .unwrap();
            wait_until_seen.recv_timeout(Duration::from_secs(10))
        });
        let reader = tokio::spawn(async move {
            let first = stream.next().await;
            seen.send(()).unwrap();
            first
        });

        let ended = Releases::new(&outbound, &|| 1).during(step).await.unwrap();
        assert_eq!(ended, Ok(()), "the event came out during the step");
        assert_eq!(reader.await.unwrap().unwrap().unwrap(), event("early"));
    }

    /// Steps that are each too short for the clock still meet it together.
    #[tokio::test]
    async fn short_steps_release_on_time_too() {
        let (outbound, mut stream) = channel(1 << 20);
        outbound
            .send_blocking(event("early"), Duration::from_secs(5))
            .unwrap();
        let mut releases = Releases::new(&outbound, &|| 1);
        let reader = tokio::spawn(async move { stream.next().await });

        let started = Instant::now();
        while !reader.is_finished() {
            assert!(started.elapsed() < Duration::from_secs(10));
            releases
                .during(tokio::task::spawn_blocking(|| ()))
                .await
                .unwrap();
        }
        assert_eq!(reader.await.unwrap().unwrap().unwrap(), event("early"));
    }

    /// Look at the clock as if it were due.
    fn when_due(releases: &mut Releases<'_>) {
        releases.due = Instant::now();
        releases.release_if_due();
    }

    /// Whether the stream has an event to hand over now.
    async fn next_now(
        stream: &mut (impl tokio_stream::Stream<Item = Result<pb::ExtractResponse, Status>> + Unpin),
    ) -> Option<pb::ExtractResponse> {
        let next =
            std::future::poll_fn(|cx| Poll::Ready(std::pin::Pin::new(&mut *stream).poll_next(cx)));
        match next.await {
            Poll::Ready(event) => Some(event.expect("the stream goes on").unwrap()),
            Poll::Pending => None,
        }
    }

    /// The first match goes out alone however small. Later ones wait until
    /// together they are no tiny frame.
    #[tokio::test]
    async fn only_the_first_timed_release_may_be_small() {
        let (outbound, mut stream) = channel(1 << 20);
        let queue = |id: &str| {
            outbound
                .send_blocking(event(id), Duration::from_secs(5))
                .unwrap();
        };
        let mut releases = Releases::new(&outbound, &|| EARLY_CALLS);

        // Nothing queued is no release.
        when_due(&mut releases);
        queue("first");
        when_due(&mut releases);
        assert_eq!(next_now(&mut stream).await, Some(event("first")));

        let half = "x".repeat(FULL_FRAME / 2);
        queue(&half);
        when_due(&mut releases);
        assert_eq!(next_now(&mut stream).await, None, "a second small one");
        queue(&half);
        when_due(&mut releases);
        assert_eq!(next_now(&mut stream).await, Some(event(&half)));
        assert_eq!(next_now(&mut stream).await, Some(event(&half)));
    }

    /// With many calls running none of them makes a small release, until
    /// enough of them have ended.
    #[tokio::test]
    async fn a_busy_server_makes_no_small_releases() {
        let (outbound, mut stream) = channel(1 << 20);
        let running = std::sync::atomic::AtomicUsize::new(EARLY_CALLS + 1);
        let count = || running.load(std::sync::atomic::Ordering::Relaxed);
        let mut releases = Releases::new(&outbound, &count);
        outbound
            .send_blocking(event("first"), Duration::from_secs(5))
            .unwrap();

        when_due(&mut releases);
        assert_eq!(next_now(&mut stream).await, None);
        running.store(EARLY_CALLS, std::sync::atomic::Ordering::Relaxed);
        when_due(&mut releases);
        assert_eq!(next_now(&mut stream).await, Some(event("first")));
    }
}

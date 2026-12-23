// SPDX-License-Identifier: Apache-2.0

//! When the driver hands queued events to the response stream.
//!
//! A full batch releases itself (see [`crate::outbound`]). A page with a few
//! matches never fills one, so the driver also releases what is queued
//! whenever it is about to wait for the upload. That is not enough for a
//! client that uploads faster than the server parses: it would see its first
//! match only after the last byte was parsed. So the driver releases the
//! first match on a clock.
//!
//! # Why only the first
//!
//! Each release is a DATA frame, and h2 (0.4.18 onward) closes a connection
//! on which too many frames under 256 bytes pile up unread, whichever calls
//! they belong to: some 140 of them with the smallest window. The server
//! cannot see what a client has read, nor how small a response gets once it
//! is compressed. So the clock adds no frame at all: `started` waits for the
//! first match, and the two go out in the one frame that `started` would
//! have had for itself.

use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;
use tonic::{Status, Streaming};

use crate::outbound::Outbound;
use crate::proto::v1 as pb;

/// How long after its start a call releases its first match, and `started`
/// if it has to wait for the upload before that.
const RELEASE_AFTER: Duration = Duration::from_millis(20);

/// The release clock of one call.
pub struct Releases<'a> {
    outbound: &'a Outbound,
    /// When a first match that is queued is released next.
    due: Instant,
    /// Until when `started` waits for a match before it goes out alone.
    opens: Instant,
    /// Something went out, so there is no first match left to time.
    opened: bool,
}

impl<'a> Releases<'a> {
    /// Start the clock.
    pub fn new(outbound: &'a Outbound) -> Self {
        let due = Instant::now() + RELEASE_AFTER;
        Self {
            outbound,
            due,
            opens: due,
            opened: false,
        }
    }

    /// Wait for a step of the parse, releasing the call's first match on
    /// time.
    ///
    /// # Errors
    ///
    /// Whatever ended `step` instead of a result.
    pub async fn during<T>(&mut self, mut step: JoinHandle<T>) -> Result<T, JoinError> {
        while !self.opened {
            // Looked at before the step is, or a run of steps that each end
            // sooner than the release is due would never meet it.
            let now = Instant::now();
            if now >= self.due {
                if self.outbound.release_first() {
                    break;
                }
                self.due = now + RELEASE_AFTER;
            }
            tokio::select! {
                biased;
                done = &mut step => return done,
                () = tokio::time::sleep_until(self.due) => {}
            }
        }
        self.opened = true;
        step.await
    }

    /// Release what is queued because the driver is about to wait for the
    /// upload. While that is `started` alone it stays, and the time until
    /// which it does is returned.
    fn release_before_a_wait(&mut self) -> Option<Instant> {
        if !self.opened && !self.outbound.release_first() && Instant::now() < self.opens {
            return Some(self.opens);
        }
        self.opened = true;
        self.outbound.flush();
        None
    }

    /// The next frame of the upload, first releasing queued events to the
    /// client if that frame is not already here, or `None` once `deadline`
    /// has passed.
    ///
    /// Events are released when the driver is about to wait, not after every
    /// chunk. Released per chunk, a client that uploads small chunks faster
    /// than they are parsed gets one tiny DATA frame each, which h2 takes for
    /// a flood.
    pub async fn next_frame(
        &mut self,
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
        // The first chunk is often just behind the options, so `started` gets
        // a moment in which it can still go out with a match.
        while let Some(held_until) = self.release_before_a_wait() {
            tokio::select! {
                biased;
                frame = next.as_mut() => return Some(frame),
                () = tokio::time::sleep_until(held_until.min(deadline)) => {}
            }
            if Instant::now() >= deadline {
                break;
            }
        }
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

        let ended = Releases::new(&outbound).during(step).await.unwrap();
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
        let mut releases = Releases::new(&outbound);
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

    /// `started` is not a match: it is held until there is one, and both
    /// then go out together. What comes after them waits for a batch.
    #[tokio::test]
    async fn only_the_first_match_is_released_on_the_clock() {
        let (outbound, mut stream) = channel(1 << 20);
        let started = || pb::extract_response::Event::Started(pb::ExtractStarted::default());
        assert!(outbound.hold(started()));
        let mut releases = Releases::new(&outbound);
        let mut step = async |event: Option<pb::ExtractResponse>| {
            releases.due = Instant::now();
            let handler = outbound.clone();
            let queue = move || {
                if let Some(event) = event {
                    handler
                        .send_blocking(event, Duration::from_secs(5))
                        .unwrap();
                }
                std::thread::sleep(3 * RELEASE_AFTER);
            };
            releases
                .during(tokio::task::spawn_blocking(queue))
                .await
                .unwrap();
        };

        step(None).await;
        assert_eq!(next_now(&mut stream).await, None, "no match yet");
        step(Some(event("first"))).await;
        let opened = next_now(&mut stream).await.expect("started");
        assert_eq!(opened.event, Some(started()));
        assert_eq!(next_now(&mut stream).await, Some(event("first")));
        step(Some(event("second"))).await;
        assert_eq!(next_now(&mut stream).await, None, "one frame only");
    }

    /// Only `started` alone is held when the driver waits for the upload: a
    /// match that is queued goes out at once, the first one and later ones.
    #[tokio::test]
    async fn a_match_is_not_held_when_the_driver_waits() {
        let (outbound, mut stream) = channel(1 << 20);
        let mut releases = Releases::new(&outbound);
        releases.opens = Instant::now() + Duration::from_secs(60);
        assert!(outbound.hold(pb::extract_response::Event::Started(
            pb::ExtractStarted::default()
        )));
        assert_eq!(releases.release_before_a_wait(), Some(releases.opens));
        assert_eq!(next_now(&mut stream).await, None, "started waits");

        for rule_id in ["first", "second"] {
            outbound
                .send_blocking(event(rule_id), Duration::from_secs(5))
                .unwrap();
            assert_eq!(releases.release_before_a_wait(), None);
            if rule_id == "first" {
                assert!(next_now(&mut stream).await.is_some(), "started");
            }
            assert_eq!(next_now(&mut stream).await, Some(event(rule_id)));
        }
    }

    /// `started` does not wait for a match longer than its moment.
    #[tokio::test]
    async fn started_goes_out_alone_after_its_moment() {
        let (outbound, mut stream) = channel(1 << 20);
        let mut releases = Releases::new(&outbound);
        assert!(outbound.hold(pb::extract_response::Event::Started(
            pb::ExtractStarted::default()
        )));
        // A step without a match moves the clock, not the moment.
        releases.due += Duration::from_secs(60);
        releases.opens = Instant::now();
        assert_eq!(releases.release_before_a_wait(), None);
        assert!(next_now(&mut stream).await.is_some());
    }

    /// Whether the stream has an event to hand over now.
    async fn next_now(stream: &mut crate::outbound::OutboundStream) -> Option<pb::ExtractResponse> {
        let next = std::future::poll_fn(|cx| {
            Poll::Ready(tokio_stream::Stream::poll_next(
                std::pin::Pin::new(&mut *stream),
                cx,
            ))
        });
        match next.await {
            Poll::Ready(event) => Some(event.expect("the stream goes on").unwrap()),
            Poll::Pending => None,
        }
    }
}

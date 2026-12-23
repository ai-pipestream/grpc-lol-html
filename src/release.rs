// SPDX-License-Identifier: Apache-2.0

//! When the driver hands queued events to the response stream.
//!
//! A full batch releases itself (see [`crate::outbound`]). A page with a few
//! matches never fills one, so the driver also releases what is queued
//! whenever it is about to wait for the upload, and, while the parse runs,
//! whenever [`gap`] has passed since the last time. Without the second rule
//! a client that uploads faster than the server parses would see its first
//! match only after the last byte was parsed.

use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;
use tonic::{Status, Streaming};

use crate::outbound::Outbound;
use crate::proto::v1 as pb;

/// The shortest time between two timed releases.
const RELEASE_AFTER: Duration = Duration::from_millis(20);

/// How long a call that has run for `age` waits before it next releases
/// events that do not fill a batch.
///
/// It grows with the call, so that a call makes fewer than a hundred timed
/// releases an hour. Each can be a tiny DATA frame, and h2 (0.4.18 onward)
/// closes the connection of a client that has let some hundred of them pile
/// up unread, which at a fixed rate of fifty a second takes a few seconds.
fn gap(age: Duration) -> Duration {
    RELEASE_AFTER.max(age / 8)
}

/// The release clock of one call.
pub struct Releases<'a> {
    outbound: &'a Outbound,
    started: Instant,
    due: Instant,
}

impl<'a> Releases<'a> {
    /// Start the clock.
    pub fn new(outbound: &'a Outbound) -> Self {
        let started = Instant::now();
        Self {
            outbound,
            started,
            due: started + gap(Duration::ZERO),
        }
    }

    /// Release what is queued if that is due.
    fn release_if_due(&mut self) {
        let now = Instant::now();
        if now >= self.due {
            self.outbound.flush();
            self.due = now + gap(now - self.started);
        }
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
    /// a flood (see [`gap`]).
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

    /// An hour of matches that never fill a batch stays below the number of
    /// tiny frames that h2 lets a client leave unread.
    #[test]
    fn a_call_makes_few_timed_releases() {
        assert_eq!(gap(Duration::ZERO), RELEASE_AFTER);
        let mut age = Duration::ZERO;
        let mut releases = 0;
        while age < Duration::from_secs(3600) {
            age += gap(age);
            releases += 1;
        }
        assert!(releases < 100, "{releases} releases");
    }
}

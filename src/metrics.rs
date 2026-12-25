// SPDX-License-Identifier: Apache-2.0

//! Process counters and the interval line they are logged on.
//!
//! The same shape as in the sibling servers: a handful of monotonic counters
//! and one log line every so often, no metrics endpoint. Counters are
//! `Relaxed`, since they are read for a log line and for tests and order
//! nothing.
//!
//! Every `Extract` call that got a stream slot is counted once as started and
//! once by how it ended, so `streams_started` less the four endings is the
//! number of calls open now.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

/// How an `Extract` call ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// With a `finished` event, the whole document parsed.
    Finished,
    /// With a `finished` event that says the memory limit cut the run short.
    BailedOut,
    /// With an `error` event.
    Errored,
    /// With a status, for a reason that has no counter of its own.
    Failed,
    /// With a status, because the client stopped sending.
    IdleTimeout,
    /// With a status, because the upload took too long in all.
    UploadTimeout,
    /// With a status, because the client stopped reading.
    NotReading,
    /// The client hung up before it had its result.
    Abandoned,
}

impl Outcome {
    /// For a call that sent nothing until the shorter of its two timeouts,
    /// for a silence and for the whole upload, ended it.
    pub fn of_silence(idle_timeout: Duration, upload_timeout: Duration) -> Self {
        if idle_timeout < upload_timeout {
            Self::IdleTimeout
        } else {
            Self::UploadTimeout
        }
    }
}

/// Monotonic counters for the lifetime of the process.
#[derive(Debug, Default)]
pub struct Metrics {
    streams_started: AtomicU64,
    streams_finished: AtomicU64,
    streams_errored: AtomicU64,
    streams_failed: AtomicU64,
    streams_abandoned: AtomicU64,
    streams_rejected_at_cap: AtomicU64,
    streams_idle_timeout: AtomicU64,
    streams_upload_timeout: AtomicU64,
    streams_not_reading: AtomicU64,
    bail_outs: AtomicU64,
    bytes_parsed: AtomicU64,
    events_out: AtomicU64,
    text_held_peak_bytes: AtomicUsize,
}

/// Every counter at one moment, or as near to one as separate reads come.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    /// `Extract` calls that got a stream slot.
    pub streams_started: u64,
    /// Calls that ended with a `finished` event, those cut short included.
    pub streams_finished: u64,
    /// Calls that ended with an `error` event.
    pub streams_errored: u64,
    /// Calls that ended with a status, the three kinds below included.
    pub streams_failed: u64,
    /// Calls whose client hung up before it had its result.
    pub streams_abandoned: u64,
    /// Calls refused because every stream slot was taken. Not in
    /// `streams_started`.
    pub streams_rejected_at_cap: u64,
    /// Calls ended because the client stopped sending.
    pub streams_idle_timeout: u64,
    /// Calls ended because the upload took too long in all.
    pub streams_upload_timeout: u64,
    /// Calls ended because the client stopped reading.
    pub streams_not_reading: u64,
    /// Finished calls that the memory limit cut short.
    pub bail_outs: u64,
    /// Document bytes the parser took.
    pub bytes_parsed: u64,
    /// Matches, text, comments, end tags and doctypes queued for clients.
    pub events_out: u64,
    /// The most text and match state one call held at once, which its memory
    /// limit bounds.
    pub text_held_peak_bytes: usize,
}

impl Metrics {
    /// Count a call refused at the stream cap.
    pub fn rejected_at_cap(&self) {
        add(&self.streams_rejected_at_cap, 1);
    }

    /// Read every counter.
    ///
    /// A call counts its start, then its ending, then the reason, and they are
    /// read the other way around: a snapshot taken meanwhile never has more
    /// endings than starts, or more of a reason than of its ending.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let read = |counter: &AtomicU64| counter.load(Ordering::Acquire);
        // The fields of a struct literal are read in the order written here.
        Snapshot {
            streams_idle_timeout: read(&self.streams_idle_timeout),
            streams_upload_timeout: read(&self.streams_upload_timeout),
            streams_not_reading: read(&self.streams_not_reading),
            bail_outs: read(&self.bail_outs),
            streams_finished: read(&self.streams_finished),
            streams_errored: read(&self.streams_errored),
            streams_failed: read(&self.streams_failed),
            streams_abandoned: read(&self.streams_abandoned),
            streams_started: read(&self.streams_started),
            streams_rejected_at_cap: read(&self.streams_rejected_at_cap),
            bytes_parsed: read(&self.bytes_parsed),
            events_out: read(&self.events_out),
            text_held_peak_bytes: self.text_held_peak_bytes.load(Ordering::Relaxed),
        }
    }

    fn ended(&self, outcome: Outcome) {
        let (ending, reason) = match outcome {
            Outcome::Finished => (&self.streams_finished, None),
            Outcome::BailedOut => (&self.streams_finished, Some(&self.bail_outs)),
            Outcome::Errored => (&self.streams_errored, None),
            Outcome::Failed => (&self.streams_failed, None),
            Outcome::IdleTimeout => (&self.streams_failed, Some(&self.streams_idle_timeout)),
            Outcome::UploadTimeout => (&self.streams_failed, Some(&self.streams_upload_timeout)),
            Outcome::NotReading => (&self.streams_failed, Some(&self.streams_not_reading)),
            Outcome::Abandoned => (&self.streams_abandoned, None),
        };
        ending.fetch_add(1, Ordering::Release);
        if let Some(reason) = reason {
            reason.fetch_add(1, Ordering::Release);
        }
    }
}

fn add(counter: &AtomicU64, amount: u64) {
    counter.fetch_add(amount, Ordering::Relaxed);
}

impl std::fmt::Display for Snapshot {
    /// One line of `key=value`, always in this order.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "metrics streams_started={} streams_finished={} streams_errored={} \
             streams_failed={} streams_abandoned={} streams_rejected_at_cap={} \
             streams_idle_timeout={} streams_upload_timeout={} streams_not_reading={} \
             bail_outs={} bytes_parsed={} events_out={} text_held_peak_bytes={}",
            self.streams_started,
            self.streams_finished,
            self.streams_errored,
            self.streams_failed,
            self.streams_abandoned,
            self.streams_rejected_at_cap,
            self.streams_idle_timeout,
            self.streams_upload_timeout,
            self.streams_not_reading,
            self.bail_outs,
            self.bytes_parsed,
            self.events_out,
            self.text_held_peak_bytes,
        )
    }
}

/// What one call's handlers count. They run on one thread at a time, and
/// many times per chunk, so they count here and the call moves the numbers to
/// the process counters once per chunk.
#[derive(Debug, Default)]
pub struct Tally {
    events: AtomicU64,
    text_peak: AtomicUsize,
}

impl Tally {
    /// Count one event queued.
    pub fn event(&self) {
        add(&self.events, 1);
    }

    /// Note that the call holds `bytes` of text and match state.
    pub fn text_held(&self, bytes: usize) {
        self.text_peak.fetch_max(bytes, Ordering::Relaxed);
    }
}

/// One `Extract` call from the moment it has its slot. Dropped, it counts the
/// call's ending: the one noted last, and the client's hanging up when none
/// was.
#[derive(Debug)]
pub struct Call {
    metrics: Arc<Metrics>,
    tally: Arc<Tally>,
    /// How the call ends if it ends now.
    pub outcome: Outcome,
}

impl Call {
    /// Count a call as started.
    pub fn start(metrics: &Arc<Metrics>) -> Self {
        add(&metrics.streams_started, 1);
        Self {
            metrics: Arc::clone(metrics),
            tally: Arc::default(),
            outcome: Outcome::Abandoned,
        }
    }

    /// Where the call's handlers count.
    pub fn tally(&self) -> Arc<Tally> {
        Arc::clone(&self.tally)
    }

    /// Count `bytes` of the document parsed, and what the handlers counted.
    pub fn parsed(&self, bytes: u64) {
        add(&self.metrics.bytes_parsed, bytes);
        add(
            &self.metrics.events_out,
            self.tally.events.swap(0, Ordering::Relaxed),
        );
        self.metrics.text_held_peak_bytes.fetch_max(
            self.tally.text_peak.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        self.parsed(0);
        self.metrics.ended(self.outcome);
    }
}

/// Log the counters every `interval`, until the last other user of them is
/// gone, and how many log lines were dropped, when they are more than the last time.
pub fn spawn_reporter(
    metrics: &Arc<Metrics>,
    interval: Duration,
    log_lines_dropped: impl Fn() -> usize + Send + 'static,
) {
    let metrics = Arc::downgrade(metrics);
    tokio::spawn(async move {
        let mut reported = 0;
        loop {
            tokio::time::sleep(interval).await;
            let Some(metrics) = metrics.upgrade() else {
                return;
            };
            let dropped = log_lines_dropped();
            if dropped > reported {
                tracing::warn!(dropped, "log lines were dropped: nobody read them");
                reported = dropped;
            }
            tracing::info!("{}", metrics.snapshot());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_line_has_every_counter_in_order() {
        let snapshot = Snapshot {
            streams_started: 1,
            streams_finished: 2,
            streams_errored: 3,
            streams_failed: 4,
            streams_abandoned: 5,
            streams_rejected_at_cap: 6,
            streams_idle_timeout: 7,
            streams_upload_timeout: 8,
            streams_not_reading: 9,
            bail_outs: 10,
            bytes_parsed: 11,
            events_out: 12,
            text_held_peak_bytes: 13,
        };
        assert_eq!(
            snapshot.to_string(),
            "metrics streams_started=1 streams_finished=2 streams_errored=3 streams_failed=4 \
             streams_abandoned=5 streams_rejected_at_cap=6 streams_idle_timeout=7 \
             streams_upload_timeout=8 streams_not_reading=9 bail_outs=10 bytes_parsed=11 \
             events_out=12 text_held_peak_bytes=13"
        );
    }

    /// Calls start and end while the counters are read, as they do when the
    /// server logs them.
    #[test]
    fn a_snapshot_never_has_more_endings_than_starts() {
        let metrics = Arc::new(Metrics::default());
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|threads| {
            for outcome in [Outcome::Finished, Outcome::IdleTimeout, Outcome::BailedOut] {
                let (metrics, done) = (&metrics, &done);
                threads.spawn(move || {
                    while !done.load(Ordering::Relaxed) {
                        Call::start(metrics).outcome = outcome;
                    }
                });
            }
            let mut wrong = None;
            for _ in 0..200_000 {
                let now = metrics.snapshot();
                let ended = now.streams_finished
                    + now.streams_errored
                    + now.streams_failed
                    + now.streams_abandoned;
                if ended > now.streams_started
                    || now.streams_idle_timeout > now.streams_failed
                    || now.bail_outs > now.streams_finished
                {
                    wrong = Some(now);
                    break;
                }
            }
            // Before the assertion, which would leave the threads running.
            done.store(true, Ordering::Relaxed);
            assert_eq!(wrong, None);
        });
    }

    /// A call counts one ending, and what its handlers counted since the last
    /// chunk is not lost with it.
    #[test]
    fn a_dropped_call_counts_its_ending_and_the_rest_of_its_tally() {
        let metrics = Arc::new(Metrics::default());
        let mut call = Call::start(&metrics);
        let tally = call.tally();
        tally.event();
        tally.text_held(70);
        call.parsed(100);
        tally.event();
        tally.event();
        tally.text_held(30);
        call.outcome = Outcome::Finished;
        call.outcome = Outcome::NotReading;
        drop(call);
        assert_eq!(
            metrics.snapshot(),
            Snapshot {
                streams_started: 1,
                streams_failed: 1,
                streams_not_reading: 1,
                bytes_parsed: 100,
                events_out: 3,
                text_held_peak_bytes: 70,
                ..Snapshot::default()
            }
        );
    }
}

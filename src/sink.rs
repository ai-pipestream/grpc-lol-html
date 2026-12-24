// SPDX-License-Identifier: Apache-2.0

//! What the content handlers of one call share: the way out for their events
//! and the count of what they hold.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::errors::HandlerStop;
use crate::metrics::Tally;
use crate::outbound::{Outbound, SendError};
use crate::proto::v1 as pb;

/// Where the handlers put events: the call's outbound queue, waiting up to
/// the send timeout for room, plus the count of text held for reassembly.
#[derive(Clone)]
pub struct Sink {
    pub outbound: Outbound,
    pub send_timeout: Duration,
    pub text: Arc<TextBudget>,
    pub active_text_matches: Arc<AtomicUsize>,
    pub tally: Arc<Tally>,
}

impl Sink {
    /// Queue one event, or stop the parse if it can no longer be delivered.
    ///
    /// Runs on the blocking pool, inside `write()`: waiting here for room is
    /// what holds the parse still for a slow client.
    pub fn emit(&self, event: pb::extract_response::Event) -> lol_html::HandlerResult {
        let response = pb::ExtractResponse { event: Some(event) };
        self.outbound
            .send_blocking(response, self.send_timeout)
            .map_err(|err| {
                match err {
                    SendError::Closed => HandlerStop::ClientGone,
                    SendError::Stalled { queued_bytes } => HandlerStop::NotReading { queued_bytes },
                }
                .into()
            })
            .inspect(|()| self.tally.event())
    }
}

/// Text reassembly and match-stack storage across one call's handlers, counted against the
/// call's memory limit.
///
/// lol-html's own limit cannot see this text. lol-html streams text out in
/// pieces precisely so that it never holds a whole node; the server holds it
/// instead, and without a count of its own one long text node, or one copy
/// per text rule, would grow without bound.
pub struct TextBudget {
    held: AtomicUsize,
    limit: usize,
    tally: Arc<Tally>,
}

impl TextBudget {
    /// A budget of `limit` bytes, whose peak goes to `tally`.
    pub fn new(limit: usize, tally: Arc<Tally>) -> Self {
        Self {
            held: AtomicUsize::new(0),
            limit,
            tally,
        }
    }

    /// The budget in bytes.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Count `bytes` more text as held, reporting whether that stays within
    /// the limit. Over it the parse ends, so the count is not rolled back.
    pub fn hold(&self, bytes: usize) -> bool {
        let held = self.held.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let within = held <= self.limit;
        if within {
            self.tally.text_held(held);
        }
        within
    }

    /// Stop counting `bytes` of text that has left the handler.
    pub fn release(&self, bytes: usize) {
        self.held.fetch_sub(bytes, Ordering::Relaxed);
    }
}

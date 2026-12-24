// SPDX-License-Identifier: Apache-2.0

//! How large one request message may be, and what the settings add up to.

use crate::rules::{MAX_RULE_ID_BYTES, MAX_RULES, MAX_SELECTOR_BYTES};

/// How much larger than its chunk a request message may be.
pub const MESSAGE_ALLOWANCE_BYTES: usize = 64 * 1024;

/// Room for the largest options frame the rule limits allow: for each rule
/// an id, a selector and the fields around them.
const LARGEST_OPTIONS_BYTES: usize = MAX_RULES * (MAX_RULE_ID_BYTES + MAX_SELECTOR_BYTES + 512);

/// The transport's limit on a request message, for a chunk cap of
/// `max_chunk_bytes`.
///
/// It is above the cap, deliberately. The two limits mean different things:
/// the cap is advice, refused with an `INVALID_ARGUMENT` that names the
/// number and says to split the document, while this is a hard backstop
/// against a hostile length prefix. Setting them equal would make the
/// backstop fire first for every ordinary overshoot, and the caller would get
/// `OutOfRange` and a sentence about decoded message lengths instead of the
/// one telling them what to do. The options frame has the same limit, so a
/// small cap does not make it smaller than that may be.
#[must_use]
pub fn message_limit(max_chunk_bytes: usize) -> usize {
    max_chunk_bytes
        .max(LARGEST_OPTIONS_BYTES)
        .saturating_add(MESSAGE_ALLOWANCE_BYTES)
}

/// The transport's limit on the message of a unary call. The largest is the
/// rule set of `ValidateSelectors`, which may be as large as in `Extract`.
pub const UNARY_MESSAGE_LIMIT: usize = LARGEST_OPTIONS_BYTES + MESSAGE_ALLOWANCE_BYTES;

/// The limits one `Extract` call has, in bytes.
#[derive(Clone, Copy, Debug)]
pub struct CallLimits {
    /// The largest inbound chunk.
    pub chunk: usize,
    /// The HTTP/2 stream window.
    pub window: usize,
    /// The events that wait for the client.
    pub outbound: usize,
    /// The memory limit a call may ask for.
    pub memory: usize,
}

impl CallLimits {
    /// The sum of these limits over `streams` calls, to size a host by.
    ///
    /// For each call: an unread window, one message as received and as
    /// decoded, its unsent events, and the memory limit once for the parser
    /// and once for the text beside it. It is not a maximum. It leaves out
    /// what the transport keeps of the responses, events that take more
    /// memory than their bytes or than the whole buffer, and calls other than
    /// `Extract`, which are as many as the streams at most and hold up to
    /// [`UNARY_MESSAGE_LIMIT`] each as received. It takes a decoded message
    /// for as large as the received one. Rules that say nothing are two bytes
    /// there and a whole struct once decoded, 36 times as much and twice that
    /// with the room their list grows by, and are refused only then.
    #[must_use]
    pub fn total(&self, streams: usize) -> usize {
        self.window
            .saturating_add(message_limit(self.chunk).saturating_mul(2))
            .saturating_add(self.outbound)
            .saturating_add(self.memory.saturating_mul(2))
            .saturating_mul(streams)
    }
}

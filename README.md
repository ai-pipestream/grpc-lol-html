# grpc-lol-html

A gRPC server that streams CSS-selector matches out of HTML, parsed with
[lol-html](https://github.com/cloudflare/lol-html), Cloudflare's streaming
rewriter and the engine behind Workers' `HTMLRewriter`.

```bash
cargo run --release
# INFO grpc_lol_html: grpc-lol-html listening addr=0.0.0.0:50057 window=4194304
```

## What it is

You send HTML chunks. It sends back what matched, as it matches.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as LolHtmlService
    participant P as lol-html parser
    C->>S: options (rules, encoding, limits)
    S->>S: compile and validate rules
    S-->>C: started { encoding, rule_count }
    loop until half-close
        C->>S: chunk of document bytes
        S->>P: feed bytes
        P-->>S: element / text / comment / doctype
        S-->>C: match events, as they occur
    end
    C->>S: half-close
    S-->>C: finished { bytes_parsed, matches_by_rule } or terminal error
```

```
client ->  [0] options { rules: [{ id: "links", selector: "a[href]", captures: [ATTRIBUTES] }] }
client ->  [1] chunk (64 KiB)
server <-        started   { encoding: "UTF-8", rule_count: 1 }
server <-        element   { rule_id: "links", attributes: [href="/about"] }
client ->  [2] chunk
server <-        element   { rule_id: "links", attributes: [href="/contact"] }
client ->  half-close
server <-        finished  { bytes_parsed: 131072, matches_by_rule: { links: 2 } }
```

There is no `document_id` and no handle to close, and that is deliberate rather
than unfinished. The sibling [grpc-calamine](../grpc-calamine) service is
handle-based because a workbook is a random-access artifact: you upload it once
and read sheet 3, then sheet 1. lol-html is a forward-only transducer. Bytes go
in, events come out, nothing is retained, and there is no document to go back
to. Wrapping it in a handle store would mean holding the whole document
server-side and re-parsing per read, which throws away the one property the
library exists for.

So server memory does not grow with document size, and **the first matches
arrive before the last byte has been uploaded**. Both are tests rather than
claims. `matches_arrive_before_the_upload_is_finished` in `tests/extract.rs`
holds the second half of a document back and still demands its match, and
`tests/memory.rs` watches the real server binary's peak RSS while feeding it
successively larger documents:

```
  document      1 MiB    16 MiB    64 MiB   128 MiB   256 MiB
  peak RSS     30 MiB    42 MiB    42 MiB    42 MiB    43 MiB
```

256 times the document for less than one and a half times the memory, and
nearly all of that is the first step, where a freshly started process touches
its buffers for the first time. Retaining documents would have put the last
column near 300 MiB. (A release build, measured with the outbound buffer
described below in place; the same harness on the previous design, on the
same machine, peaked at 46 MiB.)

Not growing with the document is not the same as costing nothing. What one
call can hold is bounded by limits rather than by its input, and the bounds
are the ones under [Safety](#safety): parser state and reassembled text by the
call's memory limit, unsent events by the outbound buffer, one in-flight chunk
by the chunk cap, and the work per element by the cap on rules. A document of
any length stays inside them, apart from the exceptions under
[Configuration](#configuration); the same test feeds the server a single 64 MiB text node and watches the peak not move.

You can also watch it happen. `demos/node-client` has a web viewer that POSTs a
document and reads the events off the same response, drawing matches as they
land and marking the byte where the first one arrived:

```bash
cargo run --release &
cd demos/node-client && npm install && npm start   # http://127.0.0.1:8080
```

> First match after **48 B of 305 B** (16% uploaded). The rest of the document
> had not been sent yet.

## Configuration

To run it locally with other settings, set them in front of the command; Ctrl-C
or SIGTERM lets open streams finish:

```bash
RUST_LOG=debug GRPC_LOL_HTML_ADDR=127.0.0.1:50057 cargo run --release
```

All optional, read at startup. Every one but the address is a positive whole
number; zero or anything that does not parse stops the server with an error
naming the variable, rather than falling back to the default:

| Variable | Default | Effect |
|---|---|---|
| `GRPC_LOL_HTML_ADDR` | `0.0.0.0:50057` | listen address |
| `GRPC_LOL_HTML_WORKERS` | CPU count | tokio worker threads |
| `GRPC_LOL_HTML_MAX_CHUNK_BYTES` | 4 MiB | largest inbound chunk accepted |
| `GRPC_LOL_HTML_WINDOW_BYTES` | 4 MiB | HTTP/2 initial stream and connection window |
| `GRPC_LOL_HTML_IDLE_TIMEOUT_MS` | 60000 | end a call whose client stops sending: an `Extract` stream without a chunk or its options frame, a `ValidateSelectors` or `GetServiceInfo` call without its whole message |
| `GRPC_LOL_HTML_UPLOAD_TIMEOUT_MS` | 600000 | end an `Extract` stream whose upload takes longer than this in all |
| `GRPC_LOL_HTML_SEND_TIMEOUT_MS` | 60000 | end a call whose client stops reading |
| `GRPC_LOL_HTML_OUTBOUND_BUFFER_BYTES` | 8 MiB | unsent events one stream may hold before the parse waits for its client |
| `GRPC_LOL_HTML_MAX_MEMORY_BYTES` | 64 MiB | ceiling on the memory limit a call may ask for |
| `GRPC_LOL_HTML_MAX_CONCURRENT_STREAMS` | 64 | cap on open `Extract` streams, and, counted apart, on `ValidateSelectors` and `GetServiceInfo` calls; past it, calls fail with `RESOURCE_EXHAUSTED` |
| `GRPC_LOL_HTML_METRICS_INTERVAL_SECS` | 60 | seconds between two log lines with the process counters |

The line the server logs when it starts to listen has
`configured_limits_bytes`, the sum of these limits over all streams. With the
defaults it is about 9 GiB, nearly all of it the 64 MiB memory limit, twice for
each of 64 calls. A call on an ordinary page holds a small part of that. Use it
to size a host, but it is not a maximum: open calls with hostile documents and
clients that do not read can take a few times as much. It leaves out events that
take more memory than they are charged for, the compressed copy of a message,
and the `ValidateSelectors` and `GetServiceInfo` calls: at most as many as the
streams, each with a message of up to 1.25 MiB. A message made of empty rules
takes far more once decoded, about 75 MiB for one of 1.25 MiB, and can be sent
as a few hundred compressed bytes. It is refused then, but only once the client
has finished sending or the idle timeout has passed. 64 such calls held 4.9 GiB.

Every `GRPC_LOL_HTML_METRICS_INTERVAL_SECS` the server logs one line that starts
with `metrics` and has these counters since it started, as `name=value`:

| Counter | Counts |
|---|---|
| `streams_started` | `Extract` calls that got a stream slot. Less the four endings below, it is the number open now |
| `streams_finished` | calls that ended with a `finished` event |
| `streams_errored` | calls that ended with an `error` event |
| `streams_failed` | calls the server ended with a status |
| `streams_abandoned` | calls whose client hung up before it had its result |
| `streams_rejected_at_cap` | calls refused because every slot was taken, not in `streams_started` |
| `streams_idle_timeout`, `streams_upload_timeout`, `streams_not_reading` | failed calls whose client stopped sending, took too long to upload, or stopped reading |
| `bail_outs` | finished calls that the memory limit cut short |
| `bytes_parsed` | document bytes the parser took |
| `events_out` | matches, text, comments, end tags and doctypes queued for clients |
| `text_held_peak_bytes` | the most text and match state one call held at once |

The idle timeout is idle, not total: it resets with every chunk that carries
document bytes, so a long document that keeps sending never trips it. It
also bounds the wait for the options frame, which starts once the call holds
a stream slot (the upload timeout does instead, if it is shorter), so clients
that open calls and send nothing cannot hold every slot. Empty
frames and empty chunks do not reset it, or a client could hold a stream open
for ever by sending nothing. The upload timeout is the total: the whole upload,
from the options frame to the half-close and including any time the parse
spends waiting on a slow reader, must finish within it, so a client trickling
a byte at a time cannot hold a stream for ever either. A stalled or overlong
upload gets `DEADLINE_EXCEEDED`, not an in-band `error` event — the contract's
error taxonomy mirrors lol-html's, and a slow client is not a parse failure.
The stream cap is per-process and per-parser, orthogonal to tonic's
per-connection `max_concurrent_streams` (1024): each open stream is a parser
instance with its own buffers, so an unbounded count would be an unbounded
memory commitment.

The send timeout is the same idea in the other direction, and idle in the same
way: every response the client takes starts it over, so a slow reader never
reaches it. A response is taken as soon as the transport has room for it, and
a text node of megabytes can take longer than the timeout to read, so the
timeout starts over only once the client could have read what it took at
64 KiB/s. A client reading at least that fast is never cut off mid-response;
one that stops reading keeps its slot past the timeout for as long as its
largest recent response takes at that rate: 16 seconds a MiB.

Events wait in a per-stream buffer bounded in bytes; when it is full the parse
waits for the client, and so does the reading of the upload. A client that takes nothing for the send timeout gets `RESOURCE_EXHAUSTED`,
its unsent events are discarded, and its stream slot goes back to the pool,
so 64 clients that never read cannot lock the service out. A call keeps its slot
until its last event is with the transport, which takes at most 64 KiB at a time,
so what an ended call leaves behind for a client that keeps the stream open is
about 128 KiB. Nothing counts such ended calls: a client can leave many of them
open on its connection. When the call is ended in the middle of a large event, the client
has a part of it, and its gRPC library may report that (tonic: `INTERNAL`,
"Unexpected EOF") in place of the status. A client that
cancels its call does not wait for that timeout: the slot is free at once when no
parse is running, and otherwise as soon as the chunks the server has already
received are parsed. Set the buffer
below 64 KiB and events go out in DATA frames small enough for some HTTP/2
clients to treat as a flood.

Logs go through [tracing](https://docs.rs/tracing): `RUST_LOG` picks the
filter (default `info`), and at that level each finished stream logs one line
with its bytes parsed, matches, bail-out flag and duration. A thread of its own
writes them, so a call never waits for whoever reads the log. While nobody does,
1024 lines wait and further ones are dropped; the server then logs how many. When
it is stopped it logs the counters once more, and waits up to a second for the
lines to be read.

The server also answers the standard gRPC health protocol
(`grpc.health.v1.Health/Check`): both the empty service name and
`lolhtml.v1.LolHtmlService` report `SERVING`, so an orchestrator can probe
the service rather than the port.

## Where you split the upload is invisible

Chunk size is a throughput knob and nothing else. `tests/extract.rs` replays
every fixture at 1, 3, 7, 64, 1024 and whole-document chunk sizes and compares
the resulting event streams **in full**: every field, including byte spans and
the final `bytes_parsed`.

This is the load-bearing test, and it earned its keep: it is what caught both
of the upstream problems described under "Two things lol-html gets wrong",
below. Neither was visible from reading the library's documentation.

## The six things clients get wrong

### 1. Text chunks are not text nodes

lol-html splits text at buffer boundaries, so one paragraph can arrive as any
number of fragments with `last_in_text_node()` marking the real end. Consuming
those directly gives you a client that looks perfect in testing and cuts words
in half in production, at document sizes you did not test.

The server reassembles by default and emits one `text` event per text node.
Set `raw_text_chunks` if you want the fragments, which keeps server memory
constant even for a single enormous text node; concatenating a node's fragments
in order reproduces the reassembled text exactly. Reassembly holds the node
until it ends, so that text counts against the call's memory limit, and a node
larger than the limit ends the run with `MEMORY_LIMIT_EXCEEDED` (or a
`bailed_out` finish, under `graceful_bail_out`) rather than arriving in
pieces nobody asked for.

Each matched instance has a one-based `match_ordinal` within its submitted
rule. `open_matches` on its start event counts matches of that rule already
open. Text and comments name the innermost open match; end tags name the
instance being closed, even when a parent's tag implicitly closes a child.
Void elements and elements left unclosed at EOF have no synthetic closing
event. Use `(rule_id, match_ordinal)` to attach content, and assign unique rule
ids when instance identity matters. Open-instance tracking shares the text
memory limit.

`document_rule.text` reports **all** document text, including nodes also
captured by element rules. Its events have ordinal zero; their
`also_reported_by_rule` flag identifies duplicates reported by an active
text-capturing rule. Keep only document events with that flag false to retain
uncaptured text without indexing captured text twice. Attribute
`value_present` distinguishes a bare attribute from an explicitly empty value,
even when byte spans were not requested.

### 2. It does not run JavaScript

No engine, no DOM, no fetching of `<script src>`. This is a tokenizer, and
whatever the server sent is what you get.

It does extract script *source*, which is the useful half: structured data
lives in `<script type="application/ld+json">` on most commercial pages, and a
selector reaches it. Price, availability and rating without a browser.

The limit that follows is real. On a client-rendered app the content is not in
the HTML at all: `sample-data/spa_shell.html` yields the string `Loading…` and
nothing else, because the `<div id="root">` is filled by a bundle this service
will never run. If you need the post-JavaScript DOM, render it with a headless
browser first and feed the result here.

### 3. Not all text is prose

`TextType` distinguishes six kinds of text, and a client that concatenates
every text event indexes minified JavaScript and CSS as body copy.

The default filter is `[DATA, RCDATA]`: prose, plus the `<title>` and
`<textarea>` contents that are also entity-decoded. Ask for `SCRIPT_DATA` or
`RAW_TEXT` by name if you want them. Only `DATA` and `RCDATA` are
entity-decoded, so the rest arrive exactly as written.

### 4. Ambiguous markup is refused, not guessed

On markup like `<select><xmp><script>` lol-html declines to pick a parse,
because picking wrong is what turned Cloudflare's own security features into
[XSS gadgets](https://portswigger.net/blog/when-security-features-collide). It
arrives as a typed terminal `error` event; everything emitted before it stands.

The escape hatch is `allow_ambiguous_markup`, deliberately phrased as an opt-in
to the unsafe behaviour rather than as lol-html's own `strict` flag. proto3 has
no field presence for bools, so a `strict` field would arrive as `false` from
every client that had not heard of it, and the safe behaviour has to be the
zero value. Conforming markup never triggers the bail-out.

### 5. Send the options frame before you await the response

The server validates options before opening the response stream, so it emits no
response headers until it has them. A client that feeds the request from a
queue and awaits the call *first* will wait forever. Clients that build the
request as an iterator never notice.

### 6. Read while you upload, not after

The server holds a bounded amount of output for each stream. When the client
is not taking it, the parse waits, and so does the reading of the upload,
which is how backpressure works and why a slow client costs the server
nothing. A client that writes the whole document before its first read turns
that into a standoff once the output outgrows the buffer: its upload blocks on
a full HTTP/2 window and it never gets to the read that would unblock it.
After the send timeout the server gives up, keeps reading the upload so the
client can finish it, and answers the first read with `RESOURCE_EXHAUSTED`.
A parse that ends before the upload does, on an in-band error or a graceful
bail-out, is different: the server reads and drops the rest of the upload at
once, so the client finishes it and reads the real result.
Small outputs fit in the buffer and work anyway, which is what makes this easy
to ship. Read on a second thread, or with an async or callback API, the same
as any bidirectional stream.

Matches are sent in batches of about 32 KiB, and sooner when a batch does not
fill: when the server waits for more of the upload, and the first match about
20 ms after the call starts or as soon after that as it is found. So a page with
one match near its start sends it early, also when the upload is faster than the
parse. That holds unless the server has to wait for the upload past the 20 ms
before it finds a match.
`started` comes with the first match, when the server waits for the
upload 20 ms or more after the call starts, or else with the result.

## Selectors: what compiles and what does not

Wider than "no tree, no selectors" suggests, and the line is worth knowing.

**Supported.** `*`, `E`, `E F`, `E > F`, `.class`, `#id`, `:not(s)`, every
attribute operator including `^=` `$=` `*=` `~=` `|=` and the `i`/`s` case
flags, plus `:nth-child(n)`, `:first-child`, `:nth-of-type(n)` and
`:first-of-type`.

**Rejected, because the answer lies in markup not yet read.** `:last-child`,
`:only-child`, `:nth-last-child(n)`, `:last-of-type`, `:only-of-type`,
`:has(s)`.

**Rejected as unimplemented.** The sibling combinators `+` and `~`.

**Rejected as meaningless in a token stream.** Namespaced selectors (`svg|a`)
and pseudo-elements (`::before`).

`:first-child` against `:last-child` is the whole idea: an element is known to
be first the moment it is seen, and cannot be known to be last until its parent
closes. None of these are pending work.

`ValidateSelectors` compiles a rule set and returns typed diagnostics without
sending a document. One cheap round trip, and selector mistakes are the most
common way to get an empty result out of this service.

`GetServiceInfo` reports the server's name, build version and the shared
`UiInfo` advertisement the ai-pipestream demo shell reads to mount this
service's web frontend as a tab.

## Safety

**Memory is capped whether or not you ask.** lol-html defaults
`max_allowed_memory_usage` to `usize::MAX`; a server taking documents off the
open web must not run that way, so an unset or zero `limits.max_bytes` means
64 MiB rather than infinity. Exceeding it is a typed error, or a truncated
success carrying `bailed_out` if you set `graceful_bail_out`. Either way the
process survives, which
`a_document_over_its_memory_cap_fails_in_band_and_the_server_survives` checks
by streaming a second document through afterwards.

**And the caller does not get the last word on it.** A request can lower its
limit but not raise it past the server's ceiling, `GRPC_LOL_HTML_MAX_MEMORY_BYTES`
(64 MiB by default); asking for more gets the ceiling, so no caller can switch
the parser's memory guard off by asking for `u64::MAX`. The text the server
holds while reassembling text nodes, summed across rules, is something
lol-html's own accounting never sees, so it has a budget of its own of the
same size: a call can hold up to twice its limit, the parser's state and the
text beside it. A preallocation larger than the limit is cut to it.

**Every buffer a call can fill has a bound.** Parser state, and separately
reassembled text: the memory limit each. Unsent events: the outbound buffer,
8 MiB per stream, with the parse waiting on the client beyond that, and the
call ended after the send timeout if the client takes nothing. One event
larger than the whole buffer still goes out, alone, charged as if it filled
the buffer exactly, so the real bound is the larger of the buffer and the
largest single event: a reassembled text node or one huge attribute value can
take a stream's queue up to the memory limit (64 MiB by default), not 8 MiB. The upload: one
message, as received and as decoded, and one HTTP/2 window that is not read
yet. The work and the output per element: at most 256 rules, with ids
of at most 256 bytes and selectors of at most 4096. So what a stream
holds follows from the configuration and not from how long the document is. The
process can hold more than the sum of these limits, see
[Configuration](#configuration).

**UTF-16 is refused up front.** lol-html's tokenizer scans for ASCII markup
bytes, so UTF-16LE/BE, ISO-2022-JP and `replacement` are rejected with
`INVALID_ARGUMENT`. Transcode first.

**A wrong encoding is counted, not hidden.** lol-html replaces a byte
sequence that is not valid in the encoding in use with U+FFFD, so a
windows-1252 page sent with no `encoding` comes back with every accented
letter replaced. `finished.malformed_sequences` is how many sequences in the
document did not decode, and `finished.encoding` is the encoding the document
ended in, which differs from `started.encoding` when
`adjust_charset_on_meta_tag` honoured a `<meta charset>`. Zero means every
byte decoded; anything else means the captured text may not be what the
document said, and the usual fix is to send the right `encoding`.

**Chunk size is capped** at 4 MiB, tunable with
`GRPC_LOL_HTML_MAX_CHUNK_BYTES`. This is not a document size limit; a document
is any number of chunks and has no ceiling. It bounds how much one message
carries, and so how long a single uninterruptible parse runs and how large a
buffer each in-flight call holds. tonic's own decoding limit is 64 KiB above it,
deliberately rather than equal, so an ordinary overshoot gets the
`INVALID_ARGUMENT` that names the limit rather than the transport's
`OutOfRange`. A larger message is refused from its length, before it is
buffered. One that is compressed is refused with `RESOURCE_EXHAUSTED` once it
has decompressed to that limit. The limit is never below about 1.25 MiB, so the
largest rule set fits also when the cap is small.

**Parsing never runs on an async worker.** Every chunk is parsed on tokio's
blocking pool, so even a very large one is one long parse on a thread nobody else
is waiting for, rather than seconds in which health checks, keepalives and
other streams cannot be served.
`a_large_chunk_is_parsed_without_holding_up_other_calls` holds a call open
mid-parse on a single-threaded runtime and requires it to be answered.

Raising the cap for larger chunks is allowed but pointless. The benchmark plateaus
around 256 KiB: 16 KiB against 1 MiB is roughly 85 against 96 MiB/s, and above
that nothing improves while the per-call buffer grows.

## Two things lol-html gets wrong

Both found by the chunk-size invariance test, both worked around at the
boundary rather than passed on to clients.

**Bare attribute source locations are unusable.** For an attribute written
without a value, lol-html reports a position that varies with chunking and can
point at bytes belonging to a different part of the tag. Reproduced directly
against the library on `<script SRC="/a.js" DEFER async>`:

```
chunk 8:   defer: name=Some(33..38)  value=Some(13..13)
chunk 64:  defer: name=None          value=None
```

Byte 13 is the start of `<script`. A real value always begins after its own
name ends, so the server drops any name/value span pair where it does not, and
bare attributes therefore carry no spans at all. `foo=""` is a real location
and keeps its spans.

**`Doctype::force_quirks()` is not public API.** lol-html computes it but gates
the accessor behind its internal `_integration_test` feature. The field number
is reserved in the proto rather than shipped always-false, so it can come back
unchanged if that accessor is ever exposed.

## Compression

The server speaks zstd in both directions — it decompresses requests and
compresses responses — but a response is compressed only for a client that
advertised the encoding, so nothing changes for one that did not ask. Match
events are repetitive small messages and compress well.

With tonic, opt in on the client:

```rust
let mut client = LolHtmlServiceClient::new(channel)
    .accept_compressed(CompressionEncoding::Zstd) // compressed responses
    .send_compressed(CompressionEncoding::Zstd); // compressed uploads
```

(grpcurl's `-encoding` knows gzip only; use a real client for zstd.)

## Is it fast

Faster over the wire than building a DOM in the same process:

```
  arm                                best        MiB/s  vs native
  in-process lol-html               41.2ms          389      1.00x
  over gRPC                         89.8ms          178      2.18x
  scraper (html5ever + DOM)        144.3ms          111      3.50x
```

16 MiB synthetic page, 135,426 matched elements, 7 interleaved iterations on a
32 core host. You pay about 2.2x against in-process lol-html for serialization
and a socket, and still beat html5ever with a DOM, which pays no transport cost
at all. Ratios are unchanged at 64 MiB.

`bench/` refuses to print numbers unless the arms agree: every matched element
folds into an order-sensitive digest, and in-process and over-the-wire must be
byte-identical. Chunk size matters less than it used to: everything from
16 KiB to 1 MiB lands within run-to-run variance, and clients that can buffer
the document whole measure fastest of all. See
[bench/RESULTS.md](bench/RESULTS.md), including two hypotheses about where the
cost goes that turned out to be wrong.

## Docker

```bash
docker build -t grpc-lol-html .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 50057:50057 grpc-lol-html
```

The build stage runs the test suite and then compiles with fat LTO and
`panic = "abort"`; a red suite fails the image rather than shipping. The
runtime is `dhi.io/debian-base:trixie-debian13` and runs as a non-root user
with no shell, which is why
health checking is the orchestrator's job over `grpc.health.v1.Health/Check`
rather than a Dockerfile `HEALTHCHECK`. Codegen is checked in, so the build
needs neither buf nor protoc.

## Building

```bash
cargo build --release
cargo test                                              # 138 tests
cargo clippy --all-targets --all-features -- -Dwarnings
buf lint && buf build
buf generate                                            # regenerate src/gen
buf build -o src/gen/file_descriptor_set.binpb          # regenerate the reflection descriptor set
demos/compare-clients.sh                                # needs a running server
```

The server also exposes gRPC reflection (v1) from a `FileDescriptorSet` checked
in at `src/gen/file_descriptor_set.binpb`: the same `buf build` output, kept
next to the generated Rust since codegen runs through buf rather than a
build.rs. Rebuild it after any proto change; with it, clients such as
`grpcurl -plaintext localhost:50057 list` need no local .proto files.

MSRV is 1.88, set by tonic 0.14 rather than by lol-html, which builds on 1.85.

The contract is the deliverable: see
[`proto/lolhtml/v1`](proto/lolhtml/v1), whose comments document every field.
`buf lint` enforces a comment on every message, enum, field, oneof and RPC.

## Not here yet

**Rewriting.** lol-html rewrites as well as it reads, and `Rewrite` will be a
second RPC on the same service carrying declarative mutations that map onto
lol-html's `Element` methods. Adding an RPC is additive, which is why the
service is named for the library rather than for `Extract`: a service name is
baked into every method path and is the one thing here that cannot be changed
additively later.

**An html5ever backend.** Deliberately not reserved as a `backend` field.
html5ever builds a tree, so it structurally cannot emit events before the
document ends, and a field implying a drop-in swap would quietly change the
streaming guarantee this contract is built on. If it lands it deserves its own
RPC that is honest about buffering.

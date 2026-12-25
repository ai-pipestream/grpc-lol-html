// SPDX-License-Identifier: Apache-2.0

//! The server's log, written on a thread of its own.
//!
//! Whoever reads the log may stop: a paused terminal, a full pipe. Then a
//! write never returns, and with the lines written where they are logged every
//! call would hang with it. Here a line is only handed over. When too many
//! wait, further ones are dropped and counted, and a server that is stopped
//! waits for the reader no longer than it says.

use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, SyncSender, TrySendError, channel, sync_channel};
use std::time::{Duration, Instant};

/// How often [`Log::finish`] looks for room in a full queue.
const LOOK_AGAIN: Duration = Duration::from_millis(10);

/// What the writing thread is handed.
enum Message {
    /// A line to write.
    Line(Vec<u8>),
    /// Answered when everything before it is written.
    Written(Sender<()>),
}

/// The way into the log, one clone for each line.
#[derive(Clone)]
pub struct Log {
    queue: SyncSender<Message>,
    lost: Arc<AtomicUsize>,
}

impl Log {
    /// Write to `out` on a thread of its own, with up to `lines` waiting.
    pub fn start(lines: usize, out: impl Write + Send + 'static) -> io::Result<Self> {
        let (queue, waiting) = sync_channel(lines);
        let lost = Arc::new(AtomicUsize::new(0));
        let log = Self {
            queue,
            lost: Arc::clone(&lost),
        };
        std::thread::Builder::new()
            .name("log".to_string())
            .spawn(move || write_lines(&waiting, out, &lost))?;
        Ok(log)
    }

    /// Lines that were dropped or could not be written.
    pub fn lost(&self) -> usize {
        self.lost.load(Ordering::Relaxed)
    }

    /// Wait until every line handed over so far is written, but no longer than
    /// `limit`. Whether they are.
    pub fn finish(&self, limit: Duration) -> bool {
        let end = Instant::now() + limit;
        let (written, answer) = channel();
        let mut message = Message::Written(written);
        while let Err(refused) = self.queue.try_send(message) {
            match refused {
                TrySendError::Full(back) if Instant::now() < end => message = back,
                _ => return false,
            }
            std::thread::sleep(LOOK_AGAIN);
        }
        answer
            .recv_timeout(end.saturating_duration_since(Instant::now()))
            .is_ok()
    }
}

/// Takes one line in each call, as `tracing_subscriber` writes them.
impl Write for Log {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        if self.queue.try_send(Message::Line(line.to_vec())).is_err() {
            self.lost.fetch_add(1, Ordering::Relaxed);
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_lines(waiting: &Receiver<Message>, mut out: impl Write, lost: &AtomicUsize) {
    for message in waiting {
        match message {
            Message::Line(line) => {
                if out.write_all(&line).and_then(|()| out.flush()).is_err() {
                    lost.fetch_add(1, Ordering::Relaxed);
                }
            }
            Message::Written(answer) => {
                // Fails when `finish` has stopped waiting, which is fine.
                let _ = answer.send(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hands every line to the test. With a channel without room, a write
    /// returns when the test takes the line.
    struct ToTest(SyncSender<Vec<u8>>);

    impl Write for ToTest {
        fn write(&mut self, line: &[u8]) -> io::Result<usize> {
            self.0
                .send(line.to_vec())
                .map(|()| line.len())
                .map_err(|_| io::ErrorKind::BrokenPipe.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    const LONG: Duration = Duration::from_secs(60);
    const SHORT: Duration = Duration::from_millis(200);

    #[test]
    fn every_line_is_written_in_order_before_the_end() {
        let (sink, lines) = sync_channel(100);
        let mut log = Log::start(100, ToTest(sink)).expect("a thread");
        for line in 0..100_u8 {
            log.write_all(&[line]).expect("handed over");
        }
        assert!(log.finish(LONG));
        let written: Vec<_> = lines.try_iter().flatten().collect();
        assert_eq!(written, (0..100).collect::<Vec<_>>());
        assert_eq!(log.lost(), 0);
    }

    #[test]
    fn a_full_queue_drops_lines_and_does_not_hold_up_the_end() {
        let (sink, lines) = sync_channel(0);
        let mut log = Log::start(2, ToTest(sink)).expect("a thread");
        // Two wait and one is being written, if the thread takes the first before
        // the last comes.
        for line in 0..10_u8 {
            log.write_all(&[line]).expect("never fails");
        }
        assert!((7..=8).contains(&log.lost()), "{}", log.lost());
        let asked = Instant::now();
        assert!(!log.finish(SHORT), "nobody reads");
        assert!(asked.elapsed() >= SHORT);

        // The reader comes back: what waited is there, and the end is reached.
        let reader = std::thread::spawn(move || lines.iter().flatten().collect::<Vec<_>>());
        assert!(log.finish(LONG));
        let kept = 10 - log.lost();
        drop(log);
        let read = reader.join().expect("the reader");
        assert_eq!(read.len(), kept, "{read:?}");
        assert_eq!(read[..2], [0, 1], "the first ones had room");
        assert!(read.is_sorted());
    }

    #[test]
    fn a_line_that_cannot_be_written_is_counted() {
        let (sink, lines) = sync_channel(0);
        drop(lines);
        let mut log = Log::start(2, ToTest(sink)).expect("a thread");
        log.write_all(b"gone").expect("handed over");
        assert!(log.finish(LONG));
        assert_eq!(log.lost(), 1);
    }
}

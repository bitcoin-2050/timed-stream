// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A TCP stream whose timeouts can be believed.

use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use crate::TimedReader;

/// What a peer takes, within one timeout, to be waited for again. Byte after byte, it would hold a write for ever.
const LEAST_PROGRESS_BYTES: usize = 16 * 1024;

/// The most bytes given to the system at once. Windows takes a single write whole, whatever its size, then nothing more
/// until the peer has read as much: with larger pieces, a peer that makes the least progress would look like one that
/// takes nothing.
const MOST_WRITTEN_AT_ONCE_BYTES: usize = if cfg!(windows) {
    LEAST_PROGRESS_BYTES
} else {
    usize::MAX
};

/// The pauses between two attempts on a stream that is full: the first, and the longest, each being twice the one before.
const SHORTEST_PAUSE: Duration = Duration::from_micros(100);
const LONGEST_PAUSE: Duration = Duration::from_millis(10);

/// A TCP stream whose timeouts can be believed, on every system: when a read fails for lack of time, what comes later is still to
/// be read; when a write does, not a byte of it has left. A program can go on after both.
///
/// [`TcpStream::set_read_timeout`] and [`TcpStream::set_write_timeout`] do not promise it. On Windows, the first may lose what
/// comes at that moment, and the second may end a write with an error and send its bytes all the same: sent again, a message
/// arrives twice. With such a timeout on a `TcpStream` of your own, close the connection at the first one.
///
/// ```no_run
/// use std::io::{ErrorKind, Read, Write};
/// use std::net::TcpStream;
/// use std::time::Duration;
///
/// use bitcoin2050_timed_stream::TimedTcpStream;
///
/// let mut stream = TimedTcpStream::new(TcpStream::connect("127.0.0.1:7000")?);
/// stream.set_read_timeout(Some(Duration::from_secs(1)))?;
/// stream.set_write_timeout(Some(Duration::from_secs(10)));
/// stream.write_all(b"what is new?")?;
///
/// let mut answer = [0; 512];
/// let count = loop {
///     match stream.read(&mut answer) {
///         Err(error) if error.kind() == ErrorKind::TimedOut => println!("still waiting"),
///         outcome => break outcome?,
///     }
/// };
/// println!("{count} bytes came");
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// The time of a write starts again each time that the peer took 16 KiB, or all there was: a slow peer is waited for, and one
/// that takes a byte now and then is not. `write_all` does not say how much of its bytes has left when it fails: to go on, call
/// `write`, which does.
///
/// From a write with a timeout to the next read, the socket does not block. A read by another thread, from a clone of the
/// `TcpStream`, would then end at once with [`ErrorKind::WouldBlock`]: give this the only handle.
#[derive(Debug)]
pub struct TimedTcpStream {
    reader: TimedReader<TcpStream>,
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
    wait: WriteWait,
    /// The system is told again only when this changes: it costs a quarter of a short write.
    is_nonblocking: bool,
}

/// The time that a peer keeps us waiting to write, over several writes.
#[derive(Debug, Default)]
struct WriteWait {
    /// `None` when the peer owes us nothing.
    since: Option<Instant>,
    /// What the peer took since then.
    taken_bytes: usize,
}

impl WriteWait {
    /// The peer took `count` bytes, all there was or not.
    fn note_taken(&mut self, count: usize, is_all: bool) {
        self.taken_bytes = self.taken_bytes.saturating_add(count);
        if is_all || self.taken_bytes >= LEAST_PROGRESS_BYTES {
            *self = WriteWait::default();
        }
    }

    /// What is left of `timeout` at `now`; `None` once it is over, and the next wait is then a new one.
    fn time_left(&mut self, timeout: Duration, now: Instant) -> Option<Duration> {
        let since = *self.since.get_or_insert(now);
        let waited = now.saturating_duration_since(since);
        let time_left = timeout
            .checked_sub(waited)
            .filter(|time_left| !time_left.is_zero());
        if time_left.is_none() {
            *self = WriteWait::default();
        }
        time_left
    }
}

impl TimedTcpStream {
    /// Takes a stream that blocks, as each one does at first. Until it is given a timeout, a read or a write waits as long as the
    /// peer does, whatever was set on `stream` before.
    #[must_use]
    pub fn new(stream: TcpStream) -> TimedTcpStream {
        TimedTcpStream {
            reader: TimedReader::new(stream),
            read_timeout: None,
            write_timeout: None,
            wait: WriteWait::default(),
            is_nonblocking: false,
        }
    }

    /// How long a write waits for a peer that takes nothing. `None` is without end.
    ///
    /// It takes the place of [`TcpStream::set_write_timeout`]: leave that one alone.
    pub fn set_write_timeout(&mut self, timeout: Option<Duration>) {
        self.write_timeout = timeout;
        self.wait = WriteWait::default();
    }

    /// How long a read waits for a peer that says nothing. `None` is without end.
    ///
    /// It takes the place of [`TcpStream::set_read_timeout`]: leave that one alone.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::InvalidInput`] for a timeout of zero, as [`TcpStream::set_read_timeout`].
    pub fn set_read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        if timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "a read timeout of zero",
            ));
        }
        self.read_timeout = timeout;
        Ok(())
    }

    /// The stream, to ask for its address or to close it for instance. It may be in the state where it does not block.
    #[must_use]
    pub fn get_ref(&self) -> &TcpStream {
        self.reader.get_ref()
    }

    /// Gives the stream back. It blocks as it did at first, and its read timeout is the one of
    /// [`TimedTcpStream::set_read_timeout`].
    ///
    /// # Errors
    ///
    /// Those of [`TcpStream::set_nonblocking`] and of [`TcpStream::set_read_timeout`].
    pub fn into_inner(mut self) -> io::Result<TcpStream> {
        self.set_nonblocking(false)?;
        let stream = self.reader.into_inner();
        stream.set_read_timeout(self.read_timeout)?;
        Ok(stream)
    }

    fn set_nonblocking(&mut self, is_nonblocking: bool) -> io::Result<()> {
        if self.is_nonblocking != is_nonblocking {
            self.get_ref().set_nonblocking(is_nonblocking)?;
            self.is_nonblocking = is_nonblocking;
        }
        Ok(())
    }
}

/// Writes to a stream that does not block: what it says that it took is what leaves. `wait` goes on from one write to the
/// next, or a peer that takes a byte of each would never be late.
fn write_within(
    stream: &mut impl Write,
    bytes: &[u8],
    timeout: Duration,
    wait: &mut WriteWait,
) -> io::Result<usize> {
    let written_at_once = bytes.get(..MOST_WRITTEN_AT_ONCE_BYTES).unwrap_or(bytes);
    let mut pause = SHORTEST_PAUSE;
    loop {
        match stream.write(written_at_once) {
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Ok(count) => {
                wait.note_taken(count, count == bytes.len());
                return Ok(count);
            }
            Err(error) => return Err(error),
        }
        let Some(time_left) = wait.time_left(timeout, Instant::now()) else {
            return Err(ErrorKind::TimedOut.into());
        };
        thread::sleep(pause.min(time_left));
        pause = pause.saturating_mul(2).min(LONGEST_PAUSE);
    }
}

impl Read for TimedTcpStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.set_nonblocking(false)?;
        match self.read_timeout {
            Some(timeout) => self.reader.read_within(buffer, timeout),
            None => self.reader.read(buffer),
        }
    }
}

impl Write for TimedTcpStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.set_nonblocking(self.write_timeout.is_some())?;
        let mut stream = self.reader.get_ref();
        match self.write_timeout {
            Some(timeout) => write_within(&mut stream, bytes, timeout, &mut self.wait),
            None => stream.write(bytes),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.reader.get_ref().flush()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]
mod tests {
    use std::io::{self, ErrorKind, Write};
    use std::time::{Duration, Instant};

    use super::{LEAST_PROGRESS_BYTES, WriteWait, write_within};

    const TIMEOUT: Duration = Duration::from_secs(10);

    /// Byte after byte, a peer would hold a write for ever.
    #[test]
    fn breaking_a_peer_that_takes_a_little_is_not_waited_for_again() {
        let start = Instant::now();
        let at_second = |second| start + Duration::from_secs(second);
        let mut wait = WriteWait::default();
        assert_eq!(wait.time_left(TIMEOUT, start), Some(TIMEOUT));

        wait.note_taken(LEAST_PROGRESS_BYTES - 1, false);

        let left = Some(Duration::from_secs(1));
        assert_eq!(wait.time_left(TIMEOUT, at_second(9)), left);
        assert_eq!(wait.time_left(TIMEOUT, at_second(10)), None);
    }

    #[test]
    fn passing_a_peer_that_takes_enough_is_waited_for_again() {
        let start = Instant::now();
        let much_later = start + 3 * TIMEOUT;
        for (taken_bytes, is_all) in [(LEAST_PROGRESS_BYTES, false), (1, true)] {
            let mut wait = WriteWait::default();
            assert_eq!(wait.time_left(TIMEOUT, start), Some(TIMEOUT));

            wait.note_taken(taken_bytes, is_all);

            assert_eq!(wait.time_left(TIMEOUT, much_later), Some(TIMEOUT));
        }
    }

    /// What was given up on can be tried again, with as much time.
    #[test]
    fn inverse_after_a_timeout_the_next_wait_is_whole() {
        let start = Instant::now();
        let mut wait = WriteWait::default();
        assert_eq!(wait.time_left(TIMEOUT, start), Some(TIMEOUT));
        assert_eq!(wait.time_left(TIMEOUT, start + TIMEOUT), None);

        let next_wait = wait.time_left(TIMEOUT, start + TIMEOUT);

        assert_eq!(next_wait, Some(TIMEOUT));
    }

    /// Takes all that it is given, whatever its size, as Windows does.
    struct TakesAll;

    impl Write for TakesAll {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// With larger pieces, a peer that makes the progress asked for in each timeout would look like one that takes nothing.
    #[test]
    fn derived_what_windows_is_given_at_once_is_the_least_progress() {
        const MESSAGE_BYTES: usize = 100_000;

        let given = write_within(
            &mut TakesAll,
            &vec![7; MESSAGE_BYTES],
            TIMEOUT,
            &mut WriteWait::default(),
        );

        let expected = if cfg!(windows) {
            LEAST_PROGRESS_BYTES
        } else {
            MESSAGE_BYTES
        };
        assert_eq!(given.unwrap(), expected);
    }

    /// Full, but for one byte each time that it is asked twice.
    #[derive(Default)]
    struct OneByteNowAndThen {
        attempt_count: usize,
    }

    impl Write for OneByteNowAndThen {
        fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
            self.attempt_count += 1;
            if self.attempt_count.is_multiple_of(2) {
                return Ok(1);
            }
            Err(ErrorKind::WouldBlock.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// None of its writes waits long, and all together they would take a second: the time is that of all of them.
    #[test]
    fn breaking_a_peer_that_takes_a_byte_of_each_write_is_late_at_last() {
        const SHORT_TIMEOUT: Duration = Duration::from_millis(20);
        let bytes = [7; 10_000];
        let mut stream = OneByteNowAndThen::default();
        let mut wait = WriteWait::default();

        let outcome = (0..bytes.len()).try_for_each(|taken_bytes| {
            let left = bytes.get(taken_bytes..).unwrap();
            write_within(&mut stream, left, SHORT_TIMEOUT, &mut wait).map(drop)
        });

        assert_eq!(outcome.unwrap_err().kind(), ErrorKind::TimedOut);
    }
}

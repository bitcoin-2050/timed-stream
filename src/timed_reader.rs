// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Reads that wait for a limited time.

use std::borrow::Borrow;
use std::io::{self, ErrorKind, Read};
use std::net::TcpStream;
use std::time::{Duration, Instant};

#[cfg(windows)]
use rustix::event::{PollFd, PollFlags, Timespec, poll};

/// How long a read waits before it looks whether the connection was left. Everywhere but on Windows, closing it from another
/// thread wakes up the one that reads. There, nothing tells that thread. Elsewhere, this only cuts a wait that no system takes,
/// like a century.
const LONGEST_BLIND_WAIT: Duration = if cfg!(windows) {
    Duration::from_millis(250)
} else {
    Duration::from_secs(3_600)
};
/// No socket takes a timeout of zero.
#[cfg(not(windows))]
const SHORTEST_WAIT: Duration = Duration::from_micros(1);

/// Reads a TCP connection, each time for a limited time, and loses nothing when that time is over: the connection can be read
/// again.
///
/// On Windows, a read that has a timeout of the socket ([`TcpStream::set_read_timeout`]) and that ends at the moment when bytes
/// come may take them, and answer with an error: the next read goes on after them. Here, the system is asked first whether
/// something came, for as long as the read may wait, and the read has nothing to wait for. Elsewhere, the timeout of the socket
/// does it, and the system is told again only when the time changes.
///
/// `S` is the stream or something that lends it, such as an `Arc<TcpStream>`: other threads may write to it. It has to block,
/// as each stream does at first, and nobody else may read it nor change its read timeout.
#[derive(Debug)]
pub struct TimedReader<S> {
    stream: S,
    told: Told,
}

/// What the system was told last of how long a read waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Told {
    /// By us, nothing.
    Nothing,
    AsLongAsItTakes,
    #[cfg_attr(
        windows,
        expect(dead_code, reason = "the system is asked before each read there")
    )]
    AtMost(Duration),
}

impl<S: Borrow<TcpStream>> TimedReader<S> {
    /// Takes a stream that blocks. Nothing is read, nor set.
    #[must_use]
    pub const fn new(stream: S) -> TimedReader<S> {
        TimedReader {
            stream,
            told: Told::Nothing,
        }
    }

    /// Reads what comes within `longest`, or up to a sixty-fourth more. Zero is for what is there already.
    ///
    /// `Ok(0)` is the end of the connection, or an empty `buffer`.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::TimedOut`] when nothing came, on every system: ask again whenever you like. Any other error is that of the
    /// connection.
    pub fn read_within(&mut self, buffer: &mut [u8], longest: Duration) -> io::Result<usize> {
        self.read_unless_left(buffer, longest, || false)
    }

    /// The same, on a connection that another thread may close meanwhile. That one first says so, where `is_left` looks, then
    /// calls [`TcpStream::shutdown`]: this ends at once, or within a quarter of a second on Windows. What came before is given all
    /// the same.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::ConnectionAborted`] once `is_left`, and those of [`TimedReader::read_within`].
    pub fn read_unless_left(
        &mut self,
        buffer: &mut [u8],
        longest: Duration,
        is_left: impl Fn() -> bool,
    ) -> io::Result<usize> {
        let start = Instant::now();
        loop {
            let time_left = longest.saturating_sub(start.elapsed());
            match self.read_once(buffer, time_left.min(LONGEST_BLIND_WAIT)) {
                Ok(count @ 1..) => return Ok(count),
                _ if is_left() => return Err(ErrorKind::ConnectionAborted.into()),
                // A system may end a wait a little early, and a signal may cut it: the clock alone says that the time is over.
                Err(error) if is_a_wait(error.kind()) => {}
                outcome => return outcome,
            }
            if start.elapsed() >= longest {
                return Err(ErrorKind::TimedOut.into());
            }
        }
    }

    #[cfg(windows)]
    fn read_once(&mut self, buffer: &mut [u8], longest: Duration) -> io::Result<usize> {
        let mut stream = self.stream.borrow();
        let longest = Timespec::try_from(longest).map_err(|_| ErrorKind::InvalidInput)?;
        let mut watched = [PollFd::new(stream, PollFlags::IN)];
        if poll(&mut watched, Some(&longest))? == 0 {
            return Err(ErrorKind::TimedOut.into());
        }
        stream.read(buffer)
    }

    #[cfg(not(windows))]
    fn read_once(&mut self, buffer: &mut [u8], longest: Duration) -> io::Result<usize> {
        let longest = longest.max(SHORTEST_WAIT);
        if !self.is_told_about(longest) {
            self.tell(Told::AtMost(longest))?;
        }
        self.stream.borrow().read(buffer)
    }

    /// Whether a read waits this long already. A sixty-fourth more is the same: with a deadline that comes nearer, most reads
    /// tell the system nothing then.
    #[cfg(not(windows))]
    fn is_told_about(&self, longest: Duration) -> bool {
        let Told::AtMost(told) = self.told else {
            return false;
        };
        told.checked_sub(longest)
            .is_some_and(|more| more <= told / 64)
    }

    fn tell(&mut self, wait: Told) -> io::Result<()> {
        let timeout = match wait {
            Told::Nothing | Told::AsLongAsItTakes => None,
            Told::AtMost(longest) => Some(longest),
        };
        match self.stream.borrow().set_read_timeout(timeout) {
            Ok(()) => self.told = wait,
            // macOS refuses it once the other end has closed the connection: a read waits for nothing then.
            Err(error) if error.kind() == ErrorKind::InvalidInput => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }
}

impl<S> TimedReader<S> {
    /// What was given to [`TimedReader::new`].
    #[must_use]
    pub const fn get_ref(&self) -> &S {
        &self.stream
    }

    /// Gives back what was given to [`TimedReader::new`]. The read timeout of the stream may be that of the last read: set it again
    /// before you read.
    #[must_use]
    pub fn into_inner(self) -> S {
        self.stream
    }
}

/// Waits for as long as it takes.
impl<S: Borrow<TcpStream>> Read for TimedReader<S> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.told != Told::AsLongAsItTakes {
            self.tell(Told::AsLongAsItTakes)?;
        }
        self.stream.borrow().read(buffer)
    }
}

fn is_a_wait(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
    )
}

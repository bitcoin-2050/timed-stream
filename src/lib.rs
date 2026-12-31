// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! TCP reads and writes that give up in time and lose no byte, on Windows too.
//!
//! The timeouts of [`TcpStream`](std::net::TcpStream) are made for a connection that is closed at the first one. On Windows,
//! a program that goes on after it loses data now and then: the documentation of
//! [`SO_RCVTIMEO`](https://learn.microsoft.com/windows/win32/winsock/sol-socket-socket-options) says: "If a blocking receive
//! call times out, the connection is in an indeterminate state and should be closed." And `SO_SNDTIMEO` has the same sentence
//! for a send.
//!
//! - [`TimedReader`] reads for a limited time, and can be asked again: what comes later is there.
//! - [`TimedTcpStream`] is a stream with both timeouts, to be used in the place of a `TcpStream`.
//!
//! ```
//! use std::io::{ErrorKind, Write};
//! use std::net::{TcpListener, TcpStream};
//! use std::time::Duration;
//!
//! use bitcoin2050_timed_stream::TimedReader;
//!
//! let listener = TcpListener::bind("127.0.0.1:0")?;
//! let mut theirs = TcpStream::connect(listener.local_addr()?)?;
//! let mut ours = TimedReader::new(listener.accept()?.0);
//! let mut buffer = [0; 512];
//!
//! let nothing = ours.read_within(&mut buffer, Duration::from_millis(20));
//! assert_eq!(nothing.unwrap_err().kind(), ErrorKind::TimedOut);
//!
//! theirs.write_all(b"here")?; // too late for the first read, and not lost
//! assert_eq!(ours.read_within(&mut buffer, Duration::from_secs(10))?, 4);
//! # Ok::<(), std::io::Error>(())
//! ```

#![warn(missing_debug_implementations)]

mod timed_reader;
mod timed_tcp_stream;

pub use timed_reader::TimedReader;
pub use timed_tcp_stream::TimedTcpStream;

/// Compiles the examples of the README with the doctests, so that they never go stale.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

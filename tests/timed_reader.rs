// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Reads that wait for a limited time, on real connections.

#![allow(
    clippy::unwrap_used,
    reason = "a failing unwrap is the test failure, with its location"
)]

mod support;

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use bitcoin2050_timed_stream::TimedReader;
use support::{LONG, connected};

const A_WHILE: Duration = Duration::from_millis(100);
/// More than the buffers of both sides hold.
const LARGE_BYTES: usize = 24 << 20;

#[test]
fn passing_what_comes_within_the_time_is_read() {
    let (ours, mut theirs) = connected();
    let mut reader = TimedReader::new(ours);
    let mut buffer = [0; 16];
    let peer = thread::spawn(move || {
        thread::sleep(A_WHILE);
        theirs.write_all(b"here").unwrap();
        theirs
    });

    let count = reader.read_within(&mut buffer, LONG).unwrap();

    assert_eq!(buffer.get(..count), Some(b"here".as_slice()));
    drop(peer.join().unwrap());
}

/// The clock says so, and not the system, which may end a wait a little early.
#[test]
fn breaking_silence_is_a_time_that_is_over_and_never_before_it_is() {
    let (ours, _theirs) = connected();
    let mut reader = TimedReader::new(ours);
    for longest in [0, 1, 7, 100].map(Duration::from_millis) {
        let started = Instant::now();

        let refusal = reader.read_within(&mut [0; 16], longest).unwrap_err();

        let waited = started.elapsed();
        assert_eq!(refusal.kind(), ErrorKind::TimedOut);
        assert!(
            waited >= longest && waited < LONG,
            "{longest:?}: {waited:?}"
        );
    }
}

#[test]
fn inverse_what_comes_after_a_time_that_is_over_is_read_by_the_next() {
    let (ours, mut theirs) = connected();
    let mut reader = TimedReader::new(ours);
    let mut buffer = [0; 16];
    for word in [b"one", b"two"] {
        let refusal = reader.read_within(&mut buffer, A_WHILE).unwrap_err();
        assert_eq!(refusal.kind(), ErrorKind::TimedOut);

        theirs.write_all(word).unwrap();

        let count = reader.read_within(&mut buffer, LONG).unwrap();
        assert_eq!(buffer.get(..count), Some(word.as_slice()));
    }
}

/// How the other end leaves.
#[derive(Debug, Clone, Copy)]
enum Leaving {
    HavingFinished,
    WithALastWord,
    WithoutReadingUs,
}

fn leave(mut theirs: TcpStream, leaving: Leaving) -> Option<TcpStream> {
    match leaving {
        Leaving::HavingFinished => {
            theirs.shutdown(Shutdown::Write).unwrap();
            return Some(theirs);
        }
        Leaving::WithALastWord => theirs.write_all(b"bye").unwrap(),
        // What we said is not read yet: the connection is cut.
        Leaving::WithoutReadingUs => assert_eq!(theirs.peek(&mut [0; 1]).unwrap(), 1),
    }
    None
}

/// All that comes until the end or an error, each read within [`LONG`].
fn heard_until_the_end(mut reader: TimedReader<TcpStream>) -> (Vec<u8>, Option<ErrorKind>) {
    let mut heard = Vec::new();
    let mut buffer = [0; 16];
    loop {
        match reader.read_within(&mut buffer, LONG) {
            Ok(0) => return (heard, None),
            Ok(count) => heard.extend(buffer.iter().take(count)),
            Err(error) => return (heard, Some(error.kind())),
        }
    }
}

/// Each end of a connection wakes up the reader, and is told as a plain read tells it.
#[test]
fn breaking_each_way_to_leave_ends_the_wait() {
    for is_waited_for in [true, false] {
        for (leaving, last_word, error) in [
            (Leaving::HavingFinished, b"".as_slice(), None),
            (Leaving::WithALastWord, b"bye", None),
            (
                Leaving::WithoutReadingUs,
                b"",
                Some(ErrorKind::ConnectionReset),
            ),
        ] {
            let (mut ours, theirs) = connected();
            if matches!(leaving, Leaving::WithoutReadingUs) {
                ours.write_all(b"never read").unwrap();
            }
            let started = Instant::now();
            let peer = thread::spawn(move || {
                if is_waited_for {
                    thread::sleep(A_WHILE);
                }
                leave(theirs, leaving)
            });
            if !is_waited_for {
                thread::sleep(A_WHILE);
            }

            let heard = heard_until_the_end(TimedReader::new(ours));

            assert_eq!(heard, (last_word.to_vec(), error), "{leaving:?}");
            assert!(started.elapsed() < LONG, "{leaving:?}");
            drop(peer.join().unwrap());
        }
    }
}

/// A connection has one reader and one writer, often two threads: the wait of the first changes nothing for the second, whose
/// writes go on waiting for room.
#[test]
fn neutral_another_thread_writes_as_before_while_we_wait() {
    let (ours, mut theirs) = connected();
    let ours = Arc::new(ours);
    let writer = {
        let ours = Arc::clone(&ours);
        thread::spawn(move || (&*ours).write_all(&vec![7; LARGE_BYTES]).unwrap())
    };
    let mut reader = TimedReader::new(ours);
    for _ in 0..5 {
        let refusal = reader
            .read_within(&mut [0; 16], Duration::from_millis(20))
            .unwrap_err();
        assert_eq!(refusal.kind(), ErrorKind::TimedOut);
    }

    let mut heard = vec![0; LARGE_BYTES];
    theirs.read_exact(&mut heard).unwrap();

    writer.join().unwrap();
    assert!(heard.iter().all(|byte| *byte == 7));
}

/// Without a limit, a read waits for as long as it takes, whatever the limit of the one before.
#[test]
fn neutral_a_plain_read_forgets_the_limits_of_the_others() {
    let (ours, mut theirs) = connected();
    let mut reader = TimedReader::new(ours);
    let refusal = reader
        .read_within(&mut [0; 16], Duration::from_millis(1))
        .unwrap_err();
    assert_eq!(refusal.kind(), ErrorKind::TimedOut);
    let peer = thread::spawn(move || {
        thread::sleep(3 * A_WHILE);
        theirs.write_all(b"here").unwrap();
        theirs
    });

    let mut heard = [0; 4];
    reader.read_exact(&mut heard).unwrap();

    assert_eq!(&heard, b"here");
    drop(peer.join().unwrap());
}

/// No system takes such a time as it is.
#[test]
fn derived_a_wait_without_end_is_a_wait_like_another() {
    let (ours, mut theirs) = connected();
    let mut reader = TimedReader::new(ours);
    theirs.write_all(b"here").unwrap();

    let count = reader.read_within(&mut [0; 16], Duration::MAX).unwrap();

    assert_eq!(count, 4);
}

/// A deadline that comes nearer from one read to the next: each still ends in its time.
#[test]
fn derived_shorter_and_shorter_waits_each_end_in_time() {
    let (ours, _theirs) = connected();
    let mut reader = TimedReader::new(ours);
    for longest_ms in (1..=40).rev() {
        let longest = Duration::from_millis(longest_ms);
        let started = Instant::now();

        let refusal = reader.read_within(&mut [0; 16], longest).unwrap_err();

        assert_eq!(refusal.kind(), ErrorKind::TimedOut);
        assert!(started.elapsed() >= longest, "{longest:?}");
    }
}

/// The connection is closed from another thread, one side or both: the one that waits for it leaves, long before its time.
#[test]
fn breaking_a_connection_that_we_leave_ends_the_wait() {
    for (sides, is_waited_for) in [
        (Shutdown::Both, true),
        (Shutdown::Both, false),
        (Shutdown::Read, true),
        (Shutdown::Read, false),
    ] {
        let (ours, _theirs) = connected();
        let ours = Arc::new(ours);
        let is_left = Arc::new(AtomicBool::new(false));
        let mut reader = TimedReader::new(Arc::clone(&ours));
        let looks = Arc::clone(&is_left);
        let wait =
            move || reader.read_unless_left(&mut [0; 16], LONG, || looks.load(Ordering::Acquire));
        let leave = || {
            is_left.store(true, Ordering::Release);
            ours.shutdown(sides).unwrap();
        };
        let started = Instant::now();

        let outcome = if is_waited_for {
            let waiting = thread::spawn(wait);
            thread::sleep(A_WHILE);
            leave();
            waiting.join().unwrap()
        } else {
            leave();
            let mut wait = wait;
            wait()
        };

        assert_eq!(outcome.unwrap_err().kind(), ErrorKind::ConnectionAborted);
        assert!(
            started.elapsed() < LONG / 6,
            "{sides:?}: {:?}",
            started.elapsed()
        );
    }
}

/// Nobody leaves: whoever looks changes nothing, neither for what comes nor for the time.
#[test]
fn neutral_a_connection_that_nobody_leaves_is_read_as_before() {
    let (ours, mut theirs) = connected();
    let mut reader = TimedReader::new(ours);
    let mut buffer = [0; 16];
    let longest = 4 * A_WHILE; // longer than one look

    let started = Instant::now();
    let refusal = reader
        .read_unless_left(&mut buffer, longest, || false)
        .unwrap_err();
    assert_eq!(refusal.kind(), ErrorKind::TimedOut);
    assert!(started.elapsed() >= longest);

    theirs.write_all(b"here").unwrap();
    let count = reader
        .read_unless_left(&mut buffer, LONG, || false)
        .unwrap();
    assert_eq!(buffer.get(..count), Some(b"here".as_slice()));
}

#[test]
fn inverse_the_stream_is_lent_and_given_back() {
    let (ours, _theirs) = connected();
    let address = ours.local_addr().unwrap();
    let reader = TimedReader::new(ours);
    assert_eq!(reader.get_ref().local_addr().unwrap(), address);

    assert_eq!(reader.into_inner().local_addr().unwrap(), address);
}

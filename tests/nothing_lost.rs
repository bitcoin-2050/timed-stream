// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! Bytes that come at the very moment when the time of a read is over.
//!
//! With the read timeout of the socket, Windows loses some of them: one message in tens of thousands that come at this moment,
//! put in the buffer by a read that answers with an error. The sender waits here on the same tick of the clock as the reader,
//! and speaks some millionths of a second later.

#![allow(
    clippy::unwrap_used,
    reason = "a failing unwrap is the test failure, with its location"
)]

mod support;

use std::io::{ErrorKind, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use bitcoin2050_timed_stream::TimedReader;
use support::{LONG, connected};

const CONNECTIONS: u64 = 300;
/// Windows ends a wait at a tick of its clock, sixty-four times a second: it takes longer to see as much.
const AIMING_TIME: Duration = Duration::from_secs(if cfg!(windows) { 20 } else { 2 });
const SHORT_WAIT: Duration = Duration::from_millis(1);
/// The sender speaks this long after the tick, at most.
const SPREAD_NS: u64 = 100_000;
const STACK_BYTES: usize = 256 * 1024;

fn next_random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// What both ends of a connection share.
struct Turns {
    begin: Barrier,
    are_over: AtomicBool,
}

/// Reads the number of each turn, in two reads when the first one ends too soon. Gives the count of turns, and how many times
/// the first one did.
fn read_each_number(ours: TcpStream, turns: &Turns) -> (u64, u64) {
    let mut reader = TimedReader::new(ours);
    let mut buffer = [0; 64];
    let mut ended_first = 0;
    let started = Instant::now();
    for turn in 0_u64.. {
        turns
            .are_over
            .store(started.elapsed() >= AIMING_TIME, Ordering::Release);
        turns.begin.wait();
        if turns.are_over.load(Ordering::Acquire) {
            return (turn, ended_first);
        }
        let mut heard: Vec<u8> = Vec::new();
        let mut wait = SHORT_WAIT;
        while heard.len() < size_of::<u64>() {
            match reader.read_within(&mut buffer, wait) {
                Ok(count) => heard.extend(buffer.iter().take(count)),
                Err(error) if error.kind() == ErrorKind::TimedOut && wait == SHORT_WAIT => {
                    ended_first += 1;
                }
                Err(error) => panic!("the number {turn} is lost: {error}"),
            }
            wait = LONG; // what did not come within it never will
        }
        assert_eq!(heard, turn.to_le_bytes());
    }
    unreachable!("the time is over before the numbers are");
}

fn send_each_number(mut theirs: TcpStream, silent: TcpStream, turns: &Turns, mut random: u64) {
    let mut nobody = TimedReader::new(silent);
    for turn in 0_u64.. {
        turns.begin.wait();
        if turns.are_over.load(Ordering::Acquire) {
            return;
        }
        let nothing = nobody.read_within(&mut [0; 8], SHORT_WAIT).unwrap_err();
        assert_eq!(nothing.kind(), ErrorKind::TimedOut);
        let woken_at = Instant::now();
        let later = Duration::from_nanos(next_random(&mut random) % SPREAD_NS);
        while woken_at.elapsed() < later {
            std::hint::spin_loop();
        }
        theirs.write_all(&turn.to_le_bytes()).unwrap();
    }
}

fn start<Told: Send + 'static>(
    work: impl FnOnce() -> Told + Send + 'static,
) -> thread::JoinHandle<Told> {
    let builder = thread::Builder::new().stack_size(STACK_BYTES);
    builder.spawn(work).unwrap()
}

#[test]
fn breaking_what_comes_as_the_time_ends_is_not_lost() {
    let mut readers = Vec::new();
    let mut senders = Vec::new();
    for connection in 1..=CONNECTIONS {
        let ((ours, theirs), (silent, nobody)) = (connected(), connected());
        let turns = Arc::new(Turns {
            begin: Barrier::new(2),
            are_over: AtomicBool::new(false),
        });
        let turns_of_the_sender = Arc::clone(&turns);
        readers.push(start(move || read_each_number(ours, &turns)));
        senders.push(start(move || {
            send_each_number(theirs, silent, &turns_of_the_sender, connection);
            drop(nobody);
        }));
    }

    // A reader that lost a number says it, and leaves its sender waiting.
    let counts: Vec<_> = readers
        .into_iter()
        .map(|reader| reader.join().unwrap())
        .collect();

    for sender in senders {
        sender.join().unwrap();
    }
    let turn_count: u64 = counts.iter().map(|(turns, _)| turns).sum();
    let ended_first: u64 = counts.iter().map(|(_, ended_first)| ended_first).sum();
    println!("{turn_count} numbers, {ended_first} of them after the end of the first read");
    assert!(ended_first > turn_count / 10, "badly aimed");
}

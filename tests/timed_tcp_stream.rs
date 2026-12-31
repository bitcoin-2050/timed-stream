// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A stream with both timeouts: what is said not to have left has not, and what comes after a timeout is read.

#![allow(
    clippy::unwrap_used,
    reason = "a failing unwrap is the test failure, with its location"
)]

mod support;

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use bitcoin2050_timed_stream::TimedTcpStream;
use support::{LONG, connected};

/// More than the buffers of both sides hold.
const LARGE_BYTES: usize = 24 << 20;

/// A peer that reads `chunk_bytes` at a time, and rests after each `chunks_before_a_rest`; gives all that it heard.
fn listen_slowly(
    mut stream: TcpStream,
    chunk_bytes: usize,
    chunks_before_a_rest: usize,
    rest: Duration,
) -> JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut heard = Vec::new();
        let mut chunk = vec![0; chunk_bytes];
        for chunk_number in 1_usize.. {
            let read_bytes = stream.read(&mut chunk).unwrap();
            if read_bytes == 0 {
                break;
            }
            heard.extend(chunk.iter().take(read_bytes));
            if chunk_number.is_multiple_of(chunks_before_a_rest) {
                thread::sleep(rest);
            }
        }
        heard
    })
}

/// Bytes that say where they are: one that is missing or there twice is seen.
fn numbered_bytes(count: u32) -> Vec<u8> {
    (0..count / 4).flat_map(u32::to_le_bytes).collect()
}

/// The peer rests longer than the timeout, again and again, and each write that fails is tried again: it hears every byte once.
#[test]
fn derived_whatever_the_timeouts_cut_the_peer_hears_each_byte_once() {
    let (ours, theirs) = connected();
    let peer = listen_slowly(theirs, 300_000, 5, Duration::from_millis(20));
    let mut stream = TimedTcpStream::new(ours);
    stream.set_write_timeout(Some(Duration::from_millis(1)));
    let said = numbered_bytes(24 << 20);
    let (mut taken_bytes, mut timeout_count) = (0, 0);

    while let Some(left @ [_, ..]) = said.get(taken_bytes..) {
        match stream.write(left) {
            Ok(count) => taken_bytes += count,
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::TimedOut);
                timeout_count += 1;
            }
        }
    }

    drop(stream);
    let heard = peer.join().unwrap();
    assert!(heard == said, "{} bytes of {}", heard.len(), said.len());
    assert!(timeout_count > 0, "nothing was cut");
}

/// The peer speaks after our timeout, twice: each word is there.
#[test]
fn passing_a_read_goes_on_after_its_timeout() {
    let (ours, mut theirs) = connected();
    let mut stream = TimedTcpStream::new(ours);
    stream
        .set_read_timeout(Some(Duration::from_millis(30)))
        .unwrap();
    let mut heard = [0; 3];
    for word in [b"one", b"two"] {
        let refusal = stream.read(&mut heard).unwrap_err();
        assert_eq!(refusal.kind(), ErrorKind::TimedOut);

        theirs.write_all(word).unwrap();

        stream.set_read_timeout(Some(LONG)).unwrap();
        stream.read_exact(&mut heard).unwrap();
        assert_eq!(&heard, word);
        stream
            .set_read_timeout(Some(Duration::from_millis(30)))
            .unwrap();
    }
}

/// As the one of the standard library, and the timeout of before stays.
#[test]
fn breaking_a_read_timeout_of_zero_is_refused() {
    let (ours, _theirs) = connected();
    let mut stream = TimedTcpStream::new(ours);
    stream
        .set_read_timeout(Some(Duration::from_millis(30)))
        .unwrap();

    let refusal = stream.set_read_timeout(Some(Duration::ZERO)).unwrap_err();

    assert_eq!(refusal.kind(), ErrorKind::InvalidInput);
    let silence = stream.read(&mut [0; 1]).unwrap_err();
    assert_eq!(silence.kind(), ErrorKind::TimedOut);
}

/// The timeouts that the stream had on its own are not ours.
#[test]
fn neutral_the_timeouts_set_on_the_stream_before_are_forgotten() {
    let (ours, mut theirs) = connected();
    ours.set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    let mut stream = TimedTcpStream::new(ours);
    let peer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(300));
        theirs.write_all(b"here").unwrap();
        theirs
    });

    let mut heard = [0; 4];
    stream.read_exact(&mut heard).unwrap();

    assert_eq!(&heard, b"here");
    drop(peer.join().unwrap());
}

/// It has the read timeout that was asked for, not what is left of the last wait.
#[test]
fn inverse_the_stream_given_back_has_the_timeout_that_was_asked_for() {
    for timeout in [None, Some(LONG)] {
        let (ours, _theirs) = connected();
        let mut stream = TimedTcpStream::new(ours);
        stream
            .set_read_timeout(Some(Duration::from_millis(1)))
            .unwrap();
        let silence = stream.read(&mut [0; 1]).unwrap_err();
        assert_eq!(silence.kind(), ErrorKind::TimedOut);
        stream.set_read_timeout(timeout).unwrap();

        let given_back = stream.into_inner().unwrap();

        assert_eq!(given_back.read_timeout().unwrap(), timeout);
    }
}

/// The peer reads nothing: the write gives up in time, and what it said to have left is all that the peer finds.
#[test]
fn breaking_a_peer_that_reads_nothing_is_given_up_and_the_count_is_right() {
    const TIMEOUT: Duration = Duration::from_millis(300);
    let (ours, mut theirs) = connected();
    let mut stream = TimedTcpStream::new(ours);
    stream.set_write_timeout(Some(TIMEOUT));
    let everything = vec![7; LARGE_BYTES];
    let mut taken_bytes = 0;

    let (refusal, waited) = loop {
        let started = Instant::now();
        match stream.write(everything.get(taken_bytes..).unwrap()) {
            Ok(count) => taken_bytes += count,
            Err(error) => break (error, started.elapsed()),
        }
        assert!(taken_bytes < LARGE_BYTES, "it took everything");
    };

    assert_eq!(refusal.kind(), ErrorKind::TimedOut);
    assert!(waited >= TIMEOUT / 2 && waited < LONG, "{waited:?}");
    stream.get_ref().shutdown(Shutdown::Write).unwrap();
    let mut heard = Vec::new();
    theirs.read_to_end(&mut heard).unwrap();
    assert_eq!(heard.len(), taken_bytes);
}

/// It takes everything, slowly: many times the timeout, and never as long as it without a byte.
#[test]
fn passing_a_slow_peer_that_takes_it_all_is_waited_for() {
    const TIMEOUT: Duration = Duration::from_secs(1);
    let (ours, theirs) = connected();
    let peer = listen_slowly(theirs, 200_000, 1, Duration::from_millis(20));
    let mut stream = TimedTcpStream::new(ours);
    stream.set_write_timeout(Some(TIMEOUT));
    let everything = vec![7; LARGE_BYTES];

    let started = Instant::now();
    stream.write_all(&everything).unwrap();
    let waited = started.elapsed();

    assert!(waited > TIMEOUT, "it had nothing to wait for: {waited:?}");
    drop(stream);
    assert_eq!(peer.join().unwrap().len(), LARGE_BYTES);
}

/// A write that ran out of time leaves the socket as it was: the next read waits for the peer.
#[test]
fn neutral_a_read_still_waits_after_a_write_given_up_on() {
    let (ours, mut theirs) = connected();
    let mut stream = TimedTcpStream::new(ours);
    stream.set_read_timeout(Some(LONG)).unwrap();
    stream.set_write_timeout(Some(Duration::from_millis(20)));
    let refusal = stream.write_all(&vec![7; LARGE_BYTES]).unwrap_err();
    assert_eq!(refusal.kind(), ErrorKind::TimedOut);
    let peer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(300));
        theirs.write_all(b"here").unwrap();
        theirs
    });

    let mut heard = [0; 4];
    stream.read_exact(&mut heard).unwrap();

    assert_eq!(&heard, b"here");
    drop(peer.join().unwrap());
}

/// The stream that is given back blocks, whatever was written before.
#[test]
fn inverse_the_stream_given_back_waits_for_its_peer() {
    let (ours, mut theirs) = connected();
    let mut stream = TimedTcpStream::new(ours);
    stream.set_write_timeout(Some(LONG));
    stream.write_all(b"question").unwrap();

    let mut stream = stream.into_inner().unwrap();

    let peer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(300));
        theirs.write_all(b"answer").unwrap();
        theirs
    });
    let mut heard = [0; 6];
    stream.read_exact(&mut heard).unwrap();
    assert_eq!(&heard, b"answer");
    drop(peer.join().unwrap());
}

/// The timeout taken away, a write waits again: the socket that did not block does.
#[test]
fn neutral_without_a_write_timeout_a_write_waits_for_its_peer() {
    let (ours, theirs) = connected();
    let peer = listen_slowly(theirs, LARGE_BYTES, 1, Duration::from_millis(100));
    let mut stream = TimedTcpStream::new(ours);
    stream.set_write_timeout(Some(Duration::from_millis(1)));
    stream.write_all(b"short").unwrap();
    stream.set_write_timeout(None);

    stream.write_all(&vec![7; LARGE_BYTES]).unwrap();

    drop(stream);
    assert_eq!(peer.join().unwrap().len(), b"short".len() + LARGE_BYTES);
}

# bitcoin2050-timed-stream

[![tests](https://github.com/bitcoin-2050/timed-stream/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/bitcoin-2050/timed-stream/actions/workflows/tests.yml) [![crates.io](https://img.shields.io/crates/v/bitcoin2050-timed-stream)](https://crates.io/crates/bitcoin2050-timed-stream) [![docs.rs](https://img.shields.io/docsrs/bitcoin2050-timed-stream)](https://docs.rs/bitcoin2050-timed-stream) [![license](https://img.shields.io/badge/license-Apache--2.0-blue)](https://github.com/bitcoin-2050/timed-stream/blob/main/LICENSE)

![bitcoin2050-timed-stream waits a second for an answer on a TCP connection, lets your program do something else, and loses no byte of what comes.](https://bitcoin2050.org/pictures/timed-stream/cover.svg)

Wait a second for an answer on a TCP connection, do something else, then wait again, and lose nothing. With the read timeout of `TcpStream`, a program on Windows loses data now and then: what comes at the very moment when the second ends is taken from the connection, and the read answers with an error. This crate waits another way there.

```sh
cargo add bitcoin2050-timed-stream
```

Paste this in `src/main.rs`, then `cargo run --release`:

```rust
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use bitcoin2050_timed_stream::TimedTcpStream;

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut theirs = TcpStream::connect(listener.local_addr()?)?;
    let answer = move || {
        thread::sleep(Duration::from_millis(2_500)); // they take their time
        theirs.write_all(b"here I am")
    };
    thread::spawn(answer);

    let mut ours = TimedTcpStream::new(listener.accept()?.0);
    ours.set_read_timeout(Some(Duration::from_secs(1)))?;
    let mut buffer = [0; 512];
    loop {
        match ours.read(&mut buffer) {
            Ok(0) => return Ok(()), // they left
            Ok(count) => println!("{count} bytes came"),
            Err(error) if error.kind() == ErrorKind::TimedOut => println!("still waiting"),
            Err(error) => return Err(error),
        }
    }
}
```

```text
still waiting
still waiting
9 bytes came
```

| You want to | Look at |
| --- | --- |
| use it in a program that has a `TcpStream` | [wrap the connection](#in-the-place-of-a-tcpstream) |
| read in one thread and write in others | [a reader](#one-thread-reads-another-one-writes) |
| end a read when another thread closes | [say that you leave](#close-the-connection-from-another-thread) |
| know what a write that timed out has sent | [writes](#writes) |
| know whether you need it at all | [what the system does](#why-not-set_read_timeout) |

**Want a whole program?** The [cookbook](https://bitcoin2050.org/cookbook/all/) has whole programs made with this crate, to run as they are and to take in your project: [recipes](#recipes).

## In the place of a `TcpStream`

Give your connection to `TimedTcpStream::new`, set both timeouts on it and not on the stream, then read and write as before:

```rust,no_run
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use bitcoin2050_timed_stream::TimedTcpStream;

fn main() -> std::io::Result<()> {
    let mut stream = TimedTcpStream::new(TcpStream::connect("127.0.0.1:7000")?);
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)));
    stream.write_all(b"what is new?\n")?;

    let mut answer = [0; 512];
    loop {
        match stream.read(&mut answer) {
            Ok(0) => return Ok(()), // they left
            Ok(count) => println!("{count} bytes came"),
            Err(error) if error.kind() == ErrorKind::TimedOut => println!("still waiting"),
            Err(error) => return Err(error),
        }
    }
}
```

It implements `Read` and `Write`; for the rest, its address for instance, the `TcpStream` is behind `get_ref`. A timeout is `ErrorKind::TimedOut` on every system, where the standard library gives `WouldBlock` on some.

## Why not `set_read_timeout`

The documentation of Windows says of [`SO_RCVTIMEO`](https://learn.microsoft.com/windows/win32/winsock/sol-socket-socket-options), which is what `TcpStream::set_read_timeout` sets: "If a blocking receive call times out, the connection is in an indeterminate state and should be closed." It has the same sentence for a send and `SO_SNDTIMEO`.

If you close the connection at the first timeout, you do not need this crate. If you go on, this is what happens on Windows Server 2025, when messages are sent on purpose within two tenths of a millisecond after the end of a wait:

| | Reads | Messages lost |
| --- | ---: | ---: |
| `TcpStream::set_read_timeout` | 674,000 | 9 |
| **This crate** | 321,000 | **0** |

Each time, the seven bytes of the message were in the buffer, and the read had answered with the error 997, "Overlapped I/O operation is in progress". Nothing says how many bytes came, and the next read goes on after them. An encrypted connection breaks there; any other one goes on with a hole.

Here, the system is asked first whether something came (`WSAPoll`), for as long as the read may wait. The read that follows has nothing to wait for. It takes the same time: with 125 connections, one for each thread, a message is read 0.14 ms after it was sent, and 0.13 ms with the timeout of the socket.

On Linux and macOS, the timeout of a read of the socket loses nothing, and this crate uses it.

## One thread reads, another one writes

![One thread reads the connection, with a time for each read, while others write to it.](https://bitcoin2050.org/pictures/timed-stream/two-threads.svg)

`TimedReader` only reads, and each read has its own time. It takes the stream, or an `Arc` of it that other threads write to:

```rust
use std::io::{ErrorKind, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use bitcoin2050_timed_stream::TimedReader;

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut theirs = TcpStream::connect(listener.local_addr()?)?;
    let ours = Arc::new(listener.accept()?.0);
    let mut reader = TimedReader::new(Arc::clone(&ours));
    let mut buffer = [0; 512];

    let nothing = reader.read_within(&mut buffer, Duration::from_millis(20));
    assert_eq!(nothing.unwrap_err().kind(), ErrorKind::TimedOut);

    (&*ours).write_all(b"are you there?")?;
    theirs.write_all(b"yes")?;
    assert_eq!(reader.read_within(&mut buffer, Duration::from_secs(10))?, 3);
    Ok(())
}
```

## Close the connection from another thread

`shutdown` wakes up the thread that reads, except on Windows, where nothing tells it. So say that you leave before you do, and give the reader the place where to look:

```rust
use std::io::ErrorKind;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use bitcoin2050_timed_stream::TimedReader;

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let _theirs = TcpStream::connect(listener.local_addr()?)?;
    let ours = Arc::new(listener.accept()?.0);
    let is_left = Arc::new(AtomicBool::new(false));

    let mut reader = TimedReader::new(Arc::clone(&ours));
    let looks = Arc::clone(&is_left);
    let reading = thread::spawn(move || {
        let an_hour = Duration::from_secs(3_600);
        reader.read_unless_left(&mut [0; 512], an_hour, || looks.load(Ordering::Acquire))
    });

    is_left.store(true, Ordering::Release);
    ours.shutdown(Shutdown::Both)?;
    let ended = reading.join().unwrap(); // within a quarter of a second on Windows, at once elsewhere
    assert_eq!(ended.unwrap_err().kind(), ErrorKind::ConnectionAborted);
    Ok(())
}
```

## Writes

![When a write runs out of time, this crate has sent nothing of it; on Windows, a TcpStream sends it all the same.](https://bitcoin2050.org/pictures/timed-stream/writes.svg)

When a `write` of `TimedTcpStream` fails for lack of time, not a byte of it has left: write it again, or close. It does so on every system, with writes that never block.

With `TcpStream::set_write_timeout`, Windows says that the time is over, and sends the bytes all the same. Written again, they arrive twice. This is what happens on Windows Server 2025, when the other end makes room as the time of the write ends:

| | Writes that gave up | Sent all the same |
| --- | ---: | ---: |
| `TcpStream::set_write_timeout` | 20 | 20 |
| **Writes that never block, as here** | 137,000 | **0** |

Its time starts again each time that the other end took 16 KiB, or all there was. A slow line is waited for; one that takes a byte now and then, to hold you, is not.

`write_all` does not say how much has left when it fails. To go on after a timeout, call `write`, which does.

## Recipes

Whole programs made with this crate, to run as they are and to take in your project: `cookbook play form-guard` shows the first one at work, once you have [the command](https://bitcoin2050.org/cookbook/#play-one).

| You want to | Take |
| --- | --- |
| keep robots away from a form | [form-guard](https://bitcoin2050.org/cookbook/consensus/form-guard/) |
| play a masked video from any moment | [serve-videos](https://bitcoin2050.org/cookbook/obfuscation/serve-videos/) |
| sign what a fleet of sensors measures | [signed-readings](https://bitcoin2050.org/cookbook/p521-schnorr/signed-readings/) |
| listen from another machine | [carry-news](https://bitcoin2050.org/cookbook/zmtp/carry-news/) |
| bring every log to one place | [collect-logs](https://bitcoin2050.org/cookbook/zmtp/collect-logs/) |
| show every player where the others are | [game-server](https://bitcoin2050.org/cookbook/zmtp/game-server/) |
| show in a web page what your programs publish, as it happens | [live-page](https://bitcoin2050.org/cookbook/zmtp/live-page/) |
| keep the same prices in every shop | [price-table](https://bitcoin2050.org/cookbook/zmtp/price-table/) |
| tell every program of a machine what just happened | [publish](https://bitcoin2050.org/cookbook/zmtp/publish/) |
| bring the measures of many sensors to your screens | [sensor-hub](https://bitcoin2050.org/cookbook/zmtp/sensor-hub/) |
| share a night of work between your computers | [share-work](https://bitcoin2050.org/cookbook/zmtp/share-work/) |
| sell from two places, without selling twice | [stock-service](https://bitcoin2050.org/cookbook/zmtp/stock-service/) |

[Every recipe](https://bitcoin2050.org/cookbook/all/) of the book, by trade or by a word.

## Check it yourself

It takes half a minute on Windows, less elsewhere.

```sh
git clone https://github.com/bitcoin-2050/timed-stream && cd timed-stream
cargo test
```

- Three hundred connections where each message is sent as the time of the read ends: all of them are read.
- Each way to leave, a goodbye, a last word or a cut, ends the wait, and is told as a plain read tells it.
- A wait never ends before its time, nor changes anything for the thread that writes.
- Whatever the timeouts cut, the other end hears each byte once.

To read the code, start with `src/timed_reader.rs`.

## Limits

One thread reads a connection: with two, one may wait beyond its time for what the other took.

Rust 1.89 or later, on Linux, macOS and Windows. One dependency, `rustix`, on Windows alone. No `unsafe` in this crate.

## License

Copyright 2026 Mounir R'Quiba. Apache License 2.0: keep the LICENSE and NOTICE files if you reuse this code.

To report a bug or send a change, read [CONTRIBUTING.md](CONTRIBUTING.md) first. Part of [Bitcoin 2050](https://bitcoin2050.org).

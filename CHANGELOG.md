# Changelog

Versions follow [semantic versioning](https://semver.org).

## 1.0.0

First version. TCP reads and writes that give up in time and lose no byte, on Windows too.

- Put `TimedTcpStream` in the place of a `TcpStream`, to read and to write: each timeout is `ErrorKind::TimedOut` on every system.
- Limit how long a read waits with `TimedTcpStream::set_read_timeout`: what comes after a timeout is there for the next read.
- Limit how long a write waits with `TimedTcpStream::set_write_timeout`: when `write` times out, not a byte of it has left.
- To go on after a write that timed out, call `write`: `write_all` does not say how much has left.
- Wait for a slow peer and not for one that holds you: the time of a write starts again once 16 KiB, or all there was, is taken.
- Choose the time of each read with `TimedReader::read_within`; zero is for what is there already.
- Read from an `Arc<TcpStream>` with `TimedReader::new`, while other threads write to it.
- End a read when another thread closes the connection, with `TimedReader::read_unless_left`.
- Read without a time limit too: through `Read` on a `TimedReader`, or with a timeout of `None` on a `TimedTcpStream`.
- Reach the stream inside with `get_ref`, and take it back with `into_inner`.
- One thread at a time may read a connection: with two, one may wait beyond its time.
- Rust 1.89 or later, on Linux, macOS and Windows. No `unsafe` in this crate; one dependency, `rustix`, on Windows alone.

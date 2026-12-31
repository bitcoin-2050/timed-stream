// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! What the tests share.

use std::net::{TcpListener, TcpStream};
use std::time::Duration;

/// For whoever only waits for the end of a test.
pub(crate) const LONG: Duration = Duration::from_secs(60);

/// Both ends of a connection of this machine.
pub(crate) fn connected() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let ours = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (theirs, _address) = listener.accept().unwrap();
    (ours, theirs)
}

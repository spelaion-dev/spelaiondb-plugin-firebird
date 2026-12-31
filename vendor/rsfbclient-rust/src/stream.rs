//! The connection's socket, split in two halves.
//!
//! Patched for SpelaionDB (PATCHED.md, 8). `op_cancel` has to reach the server while the
//! connection's thread is blocked reading the answer to a statement, so another thread must be
//! able to write to the socket meanwhile. The reading half stays with the connection's thread;
//! the writing half, with its Arc4 cipher when the wire is encrypted, is shared behind a lock
//! with the [`CancelSender`]s. Each cipher's state moves on with every byte, so a packet is
//! encrypted and written whole under that lock, and packets from the two threads never
//! interleave.

use std::{
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream},
    sync::{Arc, Mutex, MutexGuard},
};

use bytes::Bytes;
use rsfbclient_core::FbError;

use crate::arc4::Arc4;

/// Firebird tcp stream, may be encrypted.
///
/// What is written is kept until `flush` (or the next read), then sent whole under the
/// writer's lock: every request of the client is written and then flushed before its answer
/// is read.
pub(crate) struct FbStream {
    /// The reading half, read only by the connection's thread.
    reader: TcpStream,
    /// The reading half's cipher, once the wire is encrypted.
    read_rc4: Option<Arc4>,
    /// Encrypted bytes read and not decrypted yet.
    enc_buf: Box<[u8]>,
    /// What the connection's thread wrote since its last flush.
    out: Vec<u8>,
    /// The writing half, shared with the cancel senders.
    writer: Arc<Mutex<Writer>>,
}

/// The writing half of the socket, and its cipher once the wire is encrypted.
struct Writer {
    stream: TcpStream,
    rc4: Option<Arc4>,
    /// Scratch space for the encrypted packet.
    enc: Vec<u8>,
}

impl Writer {
    /// Encrypts (when the wire is) and writes one whole packet.
    fn send(&mut self, packet: &[u8]) -> io::Result<()> {
        match &mut self.rc4 {
            None => self.stream.write_all(packet)?,
            Some(rc4) => {
                self.enc.clear();
                self.enc.resize(packet.len(), 0);
                rc4.process(packet, &mut self.enc);
                self.stream.write_all(&self.enc)?;
            }
        }
        self.stream.flush()
    }
}

fn lock(writer: &Mutex<Writer>) -> MutexGuard<'_, Writer> {
    // A holder that panicked did so in `send`, on a socket the connection then gives up.
    writer.lock().unwrap_or_else(|e| e.into_inner())
}

impl FbStream {
    /// Splits `socket` in its two halves; `buf_len` is the most read at a time.
    pub(crate) fn new(socket: TcpStream, buf_len: usize) -> io::Result<Self> {
        // The clone reads: the writing half closes the connection, and on Windows a clone's
        // `shutdown` can say that the socket is not connected (10057) and leave it open, when it
        // was connected with a time limit.
        let reader = socket.try_clone()?;
        Ok(Self {
            reader,
            read_rc4: None,
            enc_buf: vec![0; buf_len].into_boxed_slice(),
            out: Vec::new(),
            writer: Arc::new(Mutex::new(Writer {
                stream: socket,
                rc4: None,
                enc: Vec::new(),
            })),
        })
    }

    /// Encrypts everything sent and received from now on with Arc4 and `key`. What was
    /// written before is sent in clear first.
    pub(crate) fn enable_arc4(&mut self, key: &[u8]) -> io::Result<()> {
        self.flush()?;
        self.read_rc4 = Some(Arc4::new(key));
        lock(&self.writer).rc4 = Some(Arc4::new(key));
        Ok(())
    }

    /// Address of the server this stream is connected to
    pub(crate) fn peer_addr(&self) -> io::Result<SocketAddr> {
        lock(&self.writer).stream.peer_addr()
    }

    /// A handle that sends `op_cancel` on this socket from any thread.
    pub(crate) fn cancel_sender(&self) -> CancelSender {
        CancelSender {
            writer: Arc::clone(&self.writer),
        }
    }
}

impl Read for FbStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // Never wait for an answer to a request still unsent.
        self.flush()?;
        match &mut self.read_rc4 {
            None => self.reader.read(buf),
            Some(rc4) => {
                let max_len = buf.len().min(self.enc_buf.len());
                let len = self.reader.read(&mut self.enc_buf[..max_len])?;
                rc4.process(&self.enc_buf[..len], &mut buf[..len]);
                Ok(len)
            }
        }
    }
}

impl Write for FbStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.out.is_empty() {
            return Ok(());
        }
        let sent = lock(&self.writer).send(&self.out);
        self.out.clear();
        sent
    }
}

/// Sends `op_cancel` on a connection, from a thread other than the one using it.
/// Patched for SpelaionDB (PATCHED.md, 8).
///
/// The server stops what the attachment is running when the cancel arrives, and the call
/// waiting for it fails with `isc_cancelled` ([`is_cancelled`]). Firebird 5 was seen to do
/// two more things, which whoever cancels has to allow for:
/// - a cancel that arrives while nothing runs is dropped, but one that arrives while a call
///   ends can be kept and fail the attachment's next call, whatever it is;
/// - a cancel stops a rollback too, which then leaves its transaction open.
///
/// `RustFbClient::cancel_operation` with `fb_cancel_disable` makes the server drop cancels,
/// and forget a kept one, until `fb_cancel_enable`.
#[derive(Clone)]
pub struct CancelSender {
    writer: Arc<Mutex<Writer>>,
}

impl CancelSender {
    /// Asks the server to stop what the attachment is running (`fb_cancel_raise`). It waits
    /// only for the connection's thread to finish writing a request, never for an answer:
    /// `op_cancel` has none.
    pub fn cancel(&self) -> Result<(), FbError> {
        let packet: Bytes = crate::wire::cancel(rsfbclient_core::ibase::fb_cancel_raise);
        lock(&self.writer).send(&packet)?;
        Ok(())
    }

    /// Closes the connection under its own thread, whose read then ends as a lost connection: at
    /// once on Linux; on Windows when the other end closes too, or the system gives it up.
    /// An error means that it may still be open. Patched for SpelaionDB (PATCHED.md, 12).
    pub fn close(&self) -> io::Result<()> {
        lock(&self.writer).stream.shutdown(std::net::Shutdown::Both)
    }
}

/// Whether `e` is the server saying that it ended the attachment or shut the database down: it
/// answers nothing more. By its message, as [`is_cancelled`]. Patched for SpelaionDB
/// (PATCHED.md, 12).
pub fn is_shut_down(e: &FbError) -> bool {
    let FbError::Sql { msg, .. } = e else {
        return false;
    };
    let first = msg.lines().next().unwrap_or_default();
    [
        rsfbclient_core::ibase::isc_att_shutdown,
        rsfbclient_core::ibase::isc_lost_db_connection,
    ]
    .iter()
    .any(|code| crate::consts::gds_to_msg(*code).trim_end() == first)
        || (first.starts_with("database ") && first.ends_with(" shutdown"))
}

/// Whether `e` is the server saying a cancel stopped the call (`isc_cancelled`). The client
/// keeps the server's message, not its code: the message is the client's own text for that
/// code (`gds_to_msg`), so it is matched exactly. Patched for SpelaionDB (PATCHED.md, 8).
pub fn is_cancelled(e: &FbError) -> bool {
    let text = crate::consts::gds_to_msg(rsfbclient_core::ibase::isc_cancelled).trim_end();
    matches!(e, FbError::Sql { msg, .. } if msg.lines().next() == Some(text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{net::TcpListener, time::Duration};

    #[test]
    fn a_cancelled_call_is_told_from_other_errors() {
        let cancelled = FbError::Sql {
            msg: "operation was cancelled".into(),
            code: -1,
        };
        assert!(is_cancelled(&cancelled));
        let with_more = FbError::Sql {
            msg: "operation was cancelled\nExecution terminated by the user".into(),
            code: -1,
        };
        assert!(is_cancelled(&with_more));
        let other = FbError::Sql {
            msg: "Dynamic SQL Error\nSQL error code = -104".into(),
            code: -104,
        };
        assert!(!is_cancelled(&other));
        assert!(!is_cancelled(&FbError::Other(
            "operation was cancelled".into()
        )));
    }

    #[test]
    fn an_ended_attachment_is_told_from_other_errors() {
        let said = |msg: &str| {
            is_shut_down(&FbError::Sql {
                msg: msg.into(),
                code: -1,
            })
        };
        assert!(said("connection shutdown\nKilled by database administrator."));
        assert!(said("connection lost to database"));
        assert!(said("database /data/a.fdb shutdown"));
        assert!(!said("operation was cancelled"));
        assert!(!said("Dynamic SQL Error\nconnection shutdown"));
    }

    /// A connected pair: the client's `FbStream` and the server's end.
    fn pair() -> (FbStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (FbStream::new(client, 64).unwrap(), server)
    }

    fn read_exactly(server: &mut TcpStream, n: usize) -> Vec<u8> {
        let mut got = vec![0; n];
        server.read_exact(&mut got).unwrap();
        got
    }

    /// On Windows, closing through a clone of a socket that was connected with a time limit, as
    /// `open_socket` does, failed a few times in a thousand: more when it was cloned at once, so
    /// it is here before the other end accepts.
    ///
    /// The other end leaves a byte unread, so that it resets the connection as it goes. Closed the
    /// usual way each one holds its port for two minutes, and Windows ran out of them.
    #[test]
    fn closing_never_fails() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        for round in 0..3000 {
            let client = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
            let mut stream = FbStream::new(client, 64).unwrap();
            let (server, _) = listener.accept().unwrap();
            stream.write_all(b"x").unwrap();
            stream.flush().unwrap();
            assert_eq!(server.peek(&mut [0; 8]).unwrap(), 1, "round {round}");
            if let Err(e) = stream.cancel_sender().close() {
                panic!("round {round}: {e}");
            }
        }
    }

    #[test]
    fn closing_reaches_the_other_end() {
        let (stream, mut server) = pair();
        stream.cancel_sender().close().unwrap();
        assert_eq!(server.read(&mut [0; 8]).unwrap(), 0);
    }

    #[test]
    fn writes_wait_for_flush_and_go_out_whole() {
        let (mut stream, mut server) = pair();
        stream.write_all(b"one ").unwrap();
        stream.write_all(b"request").unwrap();
        stream.flush().unwrap();
        assert_eq!(read_exactly(&mut server, 11), b"one request");
    }

    #[test]
    fn a_read_sends_what_was_written_first() {
        let (mut stream, mut server) = pair();
        stream.write_all(b"lazy").unwrap();
        let answer = std::thread::spawn(move || {
            assert_eq!(read_exactly(&mut server, 4), b"lazy");
            server.write_all(b"ok").unwrap();
        });
        let mut buf = [0; 2];
        stream.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ok");
        answer.join().unwrap();
    }

    /// Requests and cancels from two threads reach the server as whole packets, in the order
    /// they took the lock, and one cipher stream covers them all.
    #[test]
    fn cancels_interleave_whole_packets_with_one_cipher() {
        let (mut stream, mut server) = pair();
        let key = b"a key";
        stream.enable_arc4(key).unwrap();
        let sender = stream.cancel_sender();
        let request = vec![7u8; 1000];
        let cancel = crate::wire::cancel(rsfbclient_core::ibase::fb_cancel_raise);
        let total = 50 * request.len() + 50 * cancel.len();
        // Read while both write, so neither waits on a full socket buffer.
        let received = std::thread::spawn(move || read_exactly(&mut server, total));
        let cancels = std::thread::spawn(move || {
            for _ in 0..50 {
                sender.cancel().unwrap();
            }
        });
        for _ in 0..50 {
            stream.write_all(&request).unwrap();
            stream.flush().unwrap();
        }
        cancels.join().unwrap();
        let encrypted = received.join().unwrap();
        let mut plain = vec![0; total];
        Arc4::new(key).process(&encrypted, &mut plain);
        let (mut requests, mut cancels) = (0, 0);
        let mut rest = &plain[..];
        while !rest.is_empty() {
            if rest.starts_with(&cancel) {
                cancels += 1;
                rest = &rest[cancel.len()..];
            } else {
                assert!(rest.starts_with(&request), "a packet was cut");
                requests += 1;
                rest = &rest[request.len()..];
            }
        }
        assert_eq!((requests, cancels), (50, 50));
    }

    #[test]
    fn reads_are_decrypted_with_their_own_cipher() {
        let (mut stream, mut server) = pair();
        let key = b"a key";
        stream.enable_arc4(key).unwrap();
        // The writing half's cipher moves on; the reading half's does not follow it.
        stream.write_all(b"request").unwrap();
        stream.flush().unwrap();
        let mut answer = *b"answer";
        let mut encrypted = [0; 6];
        Arc4::new(key).process(&answer, &mut encrypted);
        server.write_all(&encrypted).unwrap();
        answer = [0; 6];
        stream.read_exact(&mut answer).unwrap();
        assert_eq!(&answer, b"answer");
    }
}

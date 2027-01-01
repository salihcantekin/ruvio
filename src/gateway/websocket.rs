//! RESP inside WebSocket binary messages: one client connection becomes one server connection,
//! and the bytes pass through as they are. Message boundaries carry no meaning.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use aws_lc_rs::digest;
use base64::{Engine, prelude::BASE64_STANDARD};
use hyper::{
    HeaderMap,
    header::{CONNECTION, HeaderName, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, WriteHalf},
    sync::{Mutex, watch},
    time::{sleep, timeout},
};

const BUFFER_BYTES: usize = 64 * 1024;
/// Proxies cut a connection that is silent for a few minutes (Azure App Service after about
/// four), so a ping goes out more often than that.
pub(super) const PING_INTERVAL: Duration = Duration::from_secs(50);
/// Pings without any byte back before the client counts as gone.
const MISSED_PINGS: u32 = 3;
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
/// Longest header of a frame this side writes.
const HEADER_BYTES: usize = 10;

const CONTINUATION: u8 = 0;
const BINARY: u8 = 2;
const CLOSE: u8 = 8;
const PING: u8 = 9;
const PONG: u8 = 10;

const NORMAL: u16 = 1000;
const GOING_AWAY: u16 = 1001;
const PROTOCOL_ERROR: u16 = 1002;

/// The `Sec-WebSocket-Accept` value, or `None` when the headers do not ask for a WebSocket.
pub(super) fn accept(headers: &HeaderMap) -> Option<String> {
    let has = |name: HeaderName, token: &str| {
        headers.get_all(name).iter().any(|value| {
            value.to_str().is_ok_and(|text| {
                text.split(',')
                    .any(|part| part.trim().eq_ignore_ascii_case(token))
            })
        })
    };
    let key = headers.get(SEC_WEBSOCKET_KEY)?;
    let valid = has(CONNECTION, "upgrade")
        && has(UPGRADE, "websocket")
        && has(SEC_WEBSOCKET_VERSION, "13")
        && BASE64_STANDARD.decode(key).is_ok_and(|key| key.len() == 16);

    valid.then(|| accept_key(key.as_bytes()))
}

fn accept_key(key: &[u8]) -> String {
    // The protocol fixes SHA-1 here; it proves that the server read the key and protects nothing.
    let mut hash = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);

    hash.update(key);
    hash.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    BASE64_STANDARD.encode(hash.finish())
}

enum Control {
    Ping(Vec<u8>),
    Close,
}

/// Takes client frames apart, wherever the bytes were split.
#[derive(Default)]
struct Decoder {
    header: [u8; 14],
    header_length: usize,
    /// Payload bytes of the current frame still to come.
    remaining: u64,
    mask: [u8; 4],
    opcode: u8,
    control: Vec<u8>,
    /// Inside a message whose last frame has not come.
    fragmented: bool,
}

impl Decoder {
    /// Appends the message bytes of `input` to `data`, and its pings and close to `controls`.
    fn feed(
        &mut self,
        mut input: &[u8],
        data: &mut Vec<u8>,
        controls: &mut Vec<Control>,
    ) -> Result<(), &'static str> {
        while !input.is_empty() {
            if self.remaining == 0 {
                let needed = self.header_needed();
                let taken = (needed - self.header_length).min(input.len());

                self.header[self.header_length..][..taken].copy_from_slice(&input[..taken]);
                self.header_length += taken;
                input = &input[taken..];
                // The first two bytes say how long the rest of the header is.
                if self.header_length < needed || self.header_length < self.header_needed() {
                    continue;
                }
                self.begin()?;
                self.header_length = 0;
            } else {
                let taken = usize::try_from(self.remaining)
                    .unwrap_or(usize::MAX)
                    .min(input.len());
                let target = if self.opcode >= CLOSE {
                    &mut self.control
                } else {
                    &mut *data
                };
                let start = target.len();

                target.extend_from_slice(&input[..taken]);
                unmask(&mut target[start..], self.mask);
                self.mask.rotate_left(taken % 4);
                self.remaining -= taken as u64;
                input = &input[taken..];
            }
            if self.remaining == 0 && self.opcode >= CLOSE {
                let payload = std::mem::take(&mut self.control);

                match self.opcode {
                    PING => controls.push(Control::Ping(payload)),
                    CLOSE => {
                        controls.push(Control::Close);
                        // Nothing counts after a close.
                        return Ok(());
                    }
                    _ => {}
                }
                self.opcode = CONTINUATION;
            }
        }

        Ok(())
    }

    fn header_needed(&self) -> usize {
        if self.header_length < 2 {
            return 2;
        }

        6 + match self.header[1] & 0x7f {
            126 => 2,
            127 => 8,
            _ => 0,
        }
    }

    fn begin(&mut self) -> Result<(), &'static str> {
        let (first, second) = (self.header[0], self.header[1]);
        let last = first & 0x80 != 0;
        let opcode = first & 0x0f;
        let (length, mask_at) = match second & 0x7f {
            126 => (
                u64::from(u16::from_be_bytes([self.header[2], self.header[3]])),
                4,
            ),
            127 => {
                let length = self.header[2..10].try_into().expect("eight bytes");

                (u64::from_be_bytes(length), 10)
            }
            short => (u64::from(short), 2),
        };

        if first & 0x70 != 0 {
            return Err("reserved bits are set");
        }
        if second & 0x80 == 0 {
            return Err("a client frame is not masked");
        }
        match opcode {
            BINARY if !self.fragmented => self.fragmented = !last,
            CONTINUATION if self.fragmented => self.fragmented = !last,
            CLOSE | PING | PONG if last && length <= 125 => {}
            _ => return Err("unexpected frame"),
        }

        self.opcode = opcode;
        self.remaining = length;
        self.mask
            .copy_from_slice(&self.header[mask_at..mask_at + 4]);

        Ok(())
    }
}

fn unmask(bytes: &mut [u8], mask: [u8; 4]) {
    let wide = u64::from_ne_bytes([
        mask[0], mask[1], mask[2], mask[3], mask[0], mask[1], mask[2], mask[3],
    ]);
    let (words, rest) = bytes.as_chunks_mut::<8>();

    for word in words {
        *word = (u64::from_ne_bytes(*word) ^ wide).to_ne_bytes();
    }
    for (byte, mask) in rest.iter_mut().zip(mask.iter().cycle()) {
        *byte ^= mask;
    }
}

/// Puts the header of a frame in front of the payload at `buffer[HEADER_BYTES..][..length]` and
/// returns where the frame starts.
fn frame_in_place(buffer: &mut [u8], opcode: u8, length: usize) -> usize {
    let start = match length {
        0..126 => {
            buffer[HEADER_BYTES - 1] = length as u8;
            HEADER_BYTES - 2
        }
        126..65536 => {
            buffer[HEADER_BYTES - 3] = 126;
            buffer[HEADER_BYTES - 2..HEADER_BYTES].copy_from_slice(&(length as u16).to_be_bytes());
            HEADER_BYTES - 4
        }
        _ => {
            buffer[1] = 127;
            buffer[2..HEADER_BYTES].copy_from_slice(&(length as u64).to_be_bytes());
            0
        }
    };

    buffer[start] = 0x80 | opcode;
    start
}

/// The sending half of a client connection.
struct Output<W> {
    half: WriteHalf<W>,
    /// A frame went out only in part, so another one would be read as its payload.
    torn: bool,
}

impl<W: AsyncWrite> Output<W> {
    async fn send(&mut self, frame: &[u8]) -> bool {
        if self.torn {
            return false;
        }
        self.torn = true;
        let sent = self.half.write_all(frame).await.is_ok() && self.half.flush().await.is_ok();

        self.torn = !sent;
        sent
    }

    async fn send_control(&mut self, opcode: u8, payload: &[u8]) -> bool {
        let mut frame = [0; HEADER_BYTES + 125];

        frame[HEADER_BYTES..][..payload.len()].copy_from_slice(payload);
        let start = frame_in_place(&mut frame, opcode, payload.len());

        self.send(&frame[start..HEADER_BYTES + payload.len()]).await
    }
}

/// Moves bytes both ways until one side ends, the client falls silent or `stop` turns true.
pub(super) async fn relay<C, S>(
    client: C,
    server: S,
    mut stop: watch::Receiver<bool>,
    ping_interval: Duration,
) where
    C: AsyncRead + AsyncWrite + Unpin,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut from_client, half) = tokio::io::split(client);
    let (mut from_server, mut to_server) = tokio::io::split(server);
    let to_client = Mutex::new(Output { half, torn: false });
    let heard = AtomicBool::new(true);
    // Only the newest ping needs an answer.
    let (pinged, mut pings) = watch::channel(Vec::new());

    let upstream = async {
        let mut decoder = Decoder::default();
        let mut buffer = vec![0; BUFFER_BYTES];
        let mut data = Vec::new();
        let mut controls = Vec::new();

        loop {
            let read = match from_client.read(&mut buffer).await {
                Ok(0) | Err(_) => return NORMAL,
                Ok(read) => read,
            };

            heard.store(true, Ordering::Relaxed);
            let decoded = decoder.feed(&buffer[..read], &mut data, &mut controls);

            if !data.is_empty() {
                if to_server.write_all(&data).await.is_err() || to_server.flush().await.is_err() {
                    return GOING_AWAY;
                }
                data.clear();
            }
            for control in controls.drain(..) {
                match control {
                    Control::Close => return NORMAL,
                    Control::Ping(payload) => drop(pinged.send_replace(payload)),
                }
            }
            if let Err(message) = decoded {
                tracing::debug!(message, "closing a websocket");
                return PROTOCOL_ERROR;
            }
        }
    };
    let downstream = async {
        let mut buffer = vec![0; HEADER_BYTES + BUFFER_BYTES];

        loop {
            let length = match from_server.read(&mut buffer[HEADER_BYTES..]).await {
                Ok(0) | Err(_) => return GOING_AWAY,
                Ok(length) => length,
            };
            let start = frame_in_place(&mut buffer, BINARY, length);
            let frame = &buffer[start..HEADER_BYTES + length];

            if !to_client.lock().await.send(frame).await {
                return GOING_AWAY;
            }
        }
    };
    let answer_pings = async {
        while pings.changed().await.is_ok() {
            let payload = pings.borrow_and_update().clone();

            if !to_client.lock().await.send_control(PONG, &payload).await {
                break;
            }
        }
        GOING_AWAY
    };
    let keep_alive = async {
        let mut missed = 0;

        loop {
            sleep(ping_interval).await;
            if heard.swap(false, Ordering::Relaxed) {
                missed = 0;
            } else {
                missed += 1;
                if missed == MISSED_PINGS {
                    return GOING_AWAY;
                }
            }
            // A reply on its way keeps the connection busy as well as a ping does.
            if let Ok(mut client) = to_client.try_lock() {
                let ping = client.send_control(PING, b"");

                if !matches!(timeout(ping_interval * MISSED_PINGS, ping).await, Ok(true)) {
                    return GOING_AWAY;
                }
            }
        }
    };
    let code = tokio::select! {
        code = upstream => code,
        code = downstream => code,
        code = answer_pings => code,
        code = keep_alive => code,
        _ = stop.wait_for(|stop| *stop) => GOING_AWAY,
    };
    let mut client = to_client.into_inner();

    let _ = timeout(CLOSE_TIMEOUT, async {
        client.send_control(CLOSE, &code.to_be_bytes()).await;
        client.half.shutdown().await
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client_frame(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![first];

        match payload.len() {
            length @ 0..126 => out.push(0x80 | length as u8),
            length @ 126..65536 => {
                out.push(0x80 | 126);
                out.extend((length as u16).to_be_bytes());
            }
            length => {
                out.push(0x80 | 127);
                out.extend((length as u64).to_be_bytes());
            }
        }
        let mask = [7, 99, 200, 31];

        out.extend(mask);
        out.extend(payload.iter().zip(mask.iter().cycle()).map(|(b, m)| b ^ m));
        out
    }

    #[test]
    fn the_accept_key_is_the_one_of_the_standard() {
        assert_eq!(
            accept_key(b"dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn frames_are_decoded_at_every_split() {
        let long: Vec<u8> = (0..300).map(|n| n as u8).collect();
        let bytes = [
            client_frame(0x02, b"first "),
            client_frame(0x89, b"hi"),
            client_frame(0x80, b"second "),
            client_frame(0x82, b""),
            client_frame(0x8a, b"late pong"),
            client_frame(0x82, &long),
            client_frame(0x88, &[3, 232]),
            b"ignored".to_vec(),
        ]
        .concat();
        let expected = [b"first second ".as_slice(), &long].concat();

        for split in 0..bytes.len() {
            let mut decoder = Decoder::default();
            let (mut data, mut controls) = (Vec::new(), Vec::new());

            decoder
                .feed(&bytes[..split], &mut data, &mut controls)
                .unwrap();
            if !matches!(controls.last(), Some(Control::Close)) {
                decoder
                    .feed(&bytes[split..], &mut data, &mut controls)
                    .unwrap();
            }
            assert_eq!(data, expected, "{split}");
            assert!(
                matches!(&controls[..], [Control::Ping(payload), Control::Close] if payload == b"hi"),
                "{split}"
            );
        }
    }

    #[test]
    fn a_large_frame_is_passed_on_before_it_ends() {
        let payload = vec![b'x'; 70_000];
        let frame = client_frame(0x82, &payload);
        let (mut data, mut controls) = (Vec::new(), Vec::new());
        let mut decoder = Decoder::default();

        decoder
            .feed(&frame[..1014], &mut data, &mut controls)
            .unwrap();
        assert_eq!(data.len(), 1000);
        decoder
            .feed(&frame[1014..], &mut data, &mut controls)
            .unwrap();
        assert_eq!(data, payload);
    }

    #[test]
    fn bad_frames_are_refused() {
        for (frame, what) in [
            (vec![0x82, 1, b'x', 0, 0, 0], "no mask"),
            (client_frame(0x81, b"text"), "text"),
            (client_frame(0xc2, b"x"), "reserved bit"),
            (client_frame(0x80, b"x"), "continues nothing"),
            (client_frame(0x09, b"x"), "fragmented ping"),
            (client_frame(0x89, &[0; 126]), "long ping"),
            (client_frame(0x83, b"x"), "unknown opcode"),
            (
                [client_frame(0x02, b"x"), client_frame(0x82, b"x")].concat(),
                "message inside a message",
            ),
        ] {
            assert!(
                Decoder::default()
                    .feed(&frame, &mut Vec::new(), &mut Vec::new())
                    .is_err(),
                "{what}"
            );
        }
    }

    #[test]
    fn frames_get_the_shortest_header() {
        for (length, header) in [
            (0, vec![0x82, 0]),
            (125, vec![0x82, 125]),
            (126, vec![0x82, 126, 0, 126]),
            (65535, vec![0x82, 126, 255, 255]),
            (65536, vec![0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0]),
        ] {
            let mut buffer = vec![0; HEADER_BYTES + length];
            let start = frame_in_place(&mut buffer, BINARY, length);

            assert_eq!(buffer[start..HEADER_BYTES], header);
        }
    }

    const LONG: Duration = Duration::from_secs(20);

    #[tokio::test]
    async fn a_silent_client_is_pinged_and_then_dropped() {
        let (mut client, near) = tokio::io::duplex(1024);
        let (_server, backend) = tokio::io::duplex(1024);
        let (_stop, stopping) = watch::channel(false);
        let relay = tokio::spawn(relay(near, backend, stopping, Duration::from_millis(20)));
        let mut received = Vec::new();

        timeout(LONG, client.read_to_end(&mut received))
            .await
            .expect("the relay ends")
            .unwrap();
        relay.await.unwrap();
        assert!(received.starts_with(&[0x89, 0]), "{received:?}");
        assert!(received.ends_with(&[0x88, 2, 3, 233]), "{received:?}");
    }

    #[tokio::test]
    async fn no_frame_follows_one_that_went_out_in_part() {
        let (mut client, near) = tokio::io::duplex(16);
        let (mut server, backend) = tokio::io::duplex(1024);
        let (stop, stopping) = watch::channel(false);
        let relay = tokio::spawn(relay(near, backend, stopping, LONG));
        let mut received = vec![0; 2];

        server.write_all(&[b'x'; 100]).await.unwrap();
        timeout(LONG, client.read_exact(&mut received))
            .await
            .expect("the frame starts")
            .unwrap();
        stop.send_replace(true);
        timeout(LONG, relay).await.expect("the relay ends").unwrap();
        timeout(LONG, client.read_to_end(&mut received))
            .await
            .expect("the connection ends")
            .unwrap();
        assert_eq!(received[..2], [0x82, 100]);
        assert!(received[2..].iter().all(|byte| *byte == b'x'));
        assert!(received.len() < 102);
    }
}

//! RESP over a WebSocket, for the server's HTTP gateway: the bytes travel in binary messages,
//! unchanged, and message boundaries mean nothing.

use std::hash::{BuildHasher, RandomState};
use std::io::{self, Read, Write};
use std::time::{Duration, Instant};

use crate::client::{ClientOptions, ReadPolicy};
use crate::error::Error;

const CONTINUATION: u8 = 0;
const BINARY: u8 = 2;
const CLOSE: u8 = 8;
const PING: u8 = 9;
const PONG: u8 = 10;

const NORMAL_CLOSURE: [u8; 2] = 1000_u16.to_be_bytes();
const MAX_CONTROL_BYTES: usize = 125;
const INPUT_BYTES: usize = 4096;
/// Payload masked per socket write. A multiple of the mask length, so every chunk starts on
/// the first mask byte.
const CHUNK_BYTES: usize = 64 * 1024;
const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_ERROR_BYTES: usize = 8 * 1024;
const ACCEPT_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// What the WebSocket needs from the stream under it, besides its bytes.
pub(crate) trait Wire: Read + Write {
    fn read_timeout(&self) -> Option<Duration>;
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;
    /// Makes later reads and writes fail instead of waiting; false when that is not possible.
    fn stop_blocking(&self) -> bool;
}

/// The parts of a `ws://` or `wss://` address.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) secure: bool,
    /// Without the brackets of an IPv6 literal.
    pub(crate) host: String,
    pub(crate) port: u16,
    path: String,
}

impl Target {
    // The messages never repeat the address: it may hold a password.
    fn parse(url: &str) -> Result<Self, Error> {
        let refuse = |why: &str| Err(Error::Protocol(format!("WebSocket URL: {why}")));

        if !url.bytes().all(|byte| byte.is_ascii_graphic()) {
            return refuse("only visible ASCII is allowed; percent-encode the rest");
        }

        let Some((scheme, rest)) = url.split_once("://") else {
            return refuse("expected ws://host[:port][/path] or wss://...");
        };
        let secure = if scheme.eq_ignore_ascii_case("ws") {
            false
        } else if scheme.eq_ignore_ascii_case("wss") {
            true
        } else {
            return refuse("the scheme must be ws or wss");
        };

        if rest.contains('#') {
            return refuse("a fragment is not allowed");
        }

        let (authority, path) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));

        if authority.contains('@') {
            return refuse("put the credentials in `username` and `password`, not in the URL");
        }

        let (host, port) = match authority.strip_prefix('[') {
            Some(bracketed) => match bracketed.split_once(']') {
                Some((host, "")) => (host, None),
                Some((host, after)) => match after.strip_prefix(':') {
                    Some(port) => (host, Some(port)),
                    None => return refuse("unexpected text after the IPv6 address"),
                },
                None => return refuse("the IPv6 address has no closing bracket"),
            },
            None => match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            },
        };

        if host.is_empty() {
            return refuse("the host is missing");
        }

        let port = match port {
            None | Some("") => default_port(secure),
            Some(port) => match port.parse() {
                Ok(port) if port != 0 => port,
                _ => return refuse("the port is not a number from 1 to 65535"),
            },
        };
        let path = match path {
            "" | "/" => "/ws".to_owned(),
            query if query.starts_with('?') => format!("/ws{query}"),
            path => path.to_owned(),
        };

        Ok(Self {
            secure,
            host: host.to_owned(),
            port,
            path,
        })
    }

    fn host_header(&self) -> String {
        let mut header = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };

        if self.port != default_port(self.secure) {
            header.push(':');
            header.push_str(&self.port.to_string());
        }

        header
    }
}

fn default_port(secure: bool) -> u16 {
    if secure { 443 } else { 80 }
}

/// Checks the options of a WebSocket connection and returns its address.
pub(crate) fn check(url: &str, options: &ClientOptions) -> Result<Target, Error> {
    let target = Target::parse(url)?;
    let refuse = |why: &str| Err(Error::Protocol(why.to_owned()));

    if !options.seeds.is_empty() {
        return refuse("a WebSocket connection has one server: `seeds` cannot be used with it");
    }

    if options.sentinel_master.is_some() {
        return refuse(
            "a WebSocket connection has one server: `sentinel_master` cannot be used with it",
        );
    }

    if options.read_policy != ReadPolicy::Primary {
        return refuse(
            "a WebSocket connection has one server: `read_policy` cannot send reads to replicas",
        );
    }

    if !target.secure && options.tls.is_some() {
        return refuse("`tls` is set but the WebSocket URL is ws://; use wss://");
    }

    if target.secure && !cfg!(feature = "tls") {
        return refuse("wss:// needs the `tls` cargo feature of ruvio-client");
    }

    token(options)?;

    Ok(target)
}

/// The bearer token the gateway logs in with.
pub(crate) fn token(options: &ClientOptions) -> Result<String, Error> {
    let Some(password) = options.password.as_deref().filter(|text| !text.is_empty()) else {
        return Err(Error::Protocol(
            "a WebSocket connection needs a password".to_owned(),
        ));
    };
    let token = match options.username.as_deref() {
        Some(username) => format!("{username}:{password}"),
        None if password.contains(':') => format!("default:{password}"),
        None => password.to_owned(),
    };

    if !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(Error::Protocol(
            "over a WebSocket the user name and password must be visible ASCII, without spaces"
                .to_owned(),
        ));
    }

    Ok(token)
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);

    for chunk in bytes.chunks(3) {
        let mut group = [0_u8; 4];

        group[1..=chunk.len()].copy_from_slice(chunk);

        let bits = u32::from_be_bytes(group);

        for index in 0..4 {
            if index <= chunk.len() {
                text.push(char::from(
                    ALPHABET[(bits >> (18 - 6 * index)) as usize & 63],
                ));
            } else {
                text.push('=');
            }
        }
    }

    text
}

fn accept_key(key: &str) -> String {
    base64(&crate::sha1::digest(
        format!("{key}{ACCEPT_GUID}").as_bytes(),
    ))
}

/// XORs `bytes` with the mask, a word at a time.
fn apply_mask(bytes: &mut [u8], mask: [u8; 4]) {
    let [a, b, c, d] = mask;
    let wide = u64::from_ne_bytes([a, b, c, d, a, b, c, d]);
    let mut words = bytes.chunks_exact_mut(8);

    for word in &mut words {
        let value = u64::from_ne_bytes(word.try_into().expect("eight bytes")) ^ wide;

        word.copy_from_slice(&value.to_ne_bytes());
    }

    for (byte, mask) in words.into_remainder().iter_mut().zip(mask.iter().cycle()) {
        *byte ^= mask;
    }
}

/// An open WebSocket, read and written as the plain byte stream it carries.
pub(crate) struct WebSocket<S: Wire> {
    wire: S,
    /// Bytes received and not yet taken: `input[start..end]`.
    input: Vec<u8>,
    start: usize,
    end: usize,
    /// Payload of the current data frame still to come.
    payload: u64,
    /// Inside a message whose last frame has not come.
    fragmented: bool,
    closed: bool,
    /// A frame went out only in part, so another one would be read as its payload.
    torn: bool,
    output: Vec<u8>,
    /// Masking keeps a payload from steering the bytes a proxy sees. SipHash of a counter
    /// under keys std seeds from the operating system cannot be predicted by whoever chooses
    /// that payload, which is all the mask has to do.
    random: RandomState,
    frames: u64,
}

impl<S: Wire> WebSocket<S> {
    /// `received` holds the bytes that came after the upgrade response.
    fn new(wire: S, mut received: Vec<u8>) -> Self {
        let end = received.len();

        received.resize(end.max(INPUT_BYTES), 0);

        Self {
            wire,
            input: received,
            start: 0,
            end,
            payload: 0,
            fragmented: false,
            closed: false,
            torn: false,
            output: Vec::with_capacity(512),
            random: RandomState::new(),
            frames: 0,
        }
    }

    pub(crate) fn wire(&self) -> &S {
        &self.wire
    }

    /// Writes `payload` as one masked frame, without touching the caller's bytes.
    fn send(&mut self, opcode: u8, payload: &[u8]) -> io::Result<()> {
        if self.torn || self.closed {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        let mask = (self.random.hash_one(self.frames) as u32).to_ne_bytes();

        self.frames = self.frames.wrapping_add(1);
        self.output.clear();
        self.output.push(0x80 | opcode);

        match payload.len() {
            length @ 0..126 => self.output.push(0x80 | length as u8),
            length @ 126..65536 => {
                self.output.push(0x80 | 126);
                self.output
                    .extend_from_slice(&(length as u16).to_be_bytes());
            }
            length => {
                self.output.push(0x80 | 127);
                self.output
                    .extend_from_slice(&(length as u64).to_be_bytes());
            }
        }

        self.output.extend_from_slice(&mask);
        self.torn = true;

        let mut chunks = payload.chunks(CHUNK_BYTES);

        loop {
            if let Some(chunk) = chunks.next() {
                let start = self.output.len();

                self.output.extend_from_slice(chunk);
                apply_mask(&mut self.output[start..], mask);
            }

            self.wire.write_all(&self.output)?;
            self.output.clear();

            if chunks.len() == 0 {
                break;
            }
        }

        self.torn = false;

        Ok(())
    }

    /// Reads more from the wire behind what is already buffered; 0 is the end of the stream.
    fn fill(&mut self) -> io::Result<usize> {
        self.input.copy_within(self.start..self.end, 0);
        self.end -= self.start;
        self.start = 0;

        let read = self.wire.read(&mut self.input[self.end..])?;

        self.end += read;

        Ok(read)
    }

    /// Takes the next frame header, or a whole control frame, out of the buffer. `None` while
    /// it is not all there.
    fn next_frame(&mut self) -> io::Result<Option<u8>> {
        let bytes = &self.input[self.start..self.end];
        let [first, second, ..] = *bytes else {
            return Ok(None);
        };
        let (last, opcode) = (first & 0x80 != 0, first & 0x0f);
        let short = second & 0x7f;

        if first & 0x70 != 0 {
            return Err(violation("reserved bits are set"));
        }

        if second & 0x80 != 0 {
            return Err(violation("a server frame is masked"));
        }

        match opcode {
            BINARY if !self.fragmented => {}
            CONTINUATION if self.fragmented => {}
            CLOSE | PING | PONG if last && usize::from(short) <= MAX_CONTROL_BYTES => {
                let length = 2 + usize::from(short);

                if bytes.len() < length {
                    return Ok(None);
                }

                let mut control = [0; MAX_CONTROL_BYTES];
                let payload = &mut control[..usize::from(short)];

                payload.copy_from_slice(&bytes[2..length]);
                self.start += length;

                match opcode {
                    PING => self.send(PONG, payload).and_then(|()| self.wire.flush())?,
                    CLOSE => {
                        // The answer is a courtesy: the connection is over either way.
                        let _ = self.send(CLOSE, payload).and_then(|()| self.wire.flush());

                        self.closed = true;
                    }
                    _ => {}
                }

                return Ok(Some(opcode));
            }
            _ => return Err(violation("unexpected frame")),
        }

        let (length, header) = match short {
            126 => match bytes.get(2..4) {
                Some(field) => (
                    u64::from(u16::from_be_bytes(field.try_into().expect("two bytes"))),
                    4,
                ),
                None => return Ok(None),
            },
            127 => match bytes.get(2..10) {
                Some(field) => (
                    u64::from_be_bytes(field.try_into().expect("eight bytes")),
                    10,
                ),
                None => return Ok(None),
            },
            short => (u64::from(short), 2),
        };

        if length > i64::MAX as u64 {
            return Err(violation("frame length is out of range"));
        }

        self.start += header;
        self.payload = length;
        self.fragmented = !last;

        Ok(Some(opcode))
    }
}

fn violation(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("WebSocket: {what}"))
}

impl<S: Wire> Read for WebSocket<S> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }

        let mut control_since = None;

        loop {
            if self.closed {
                return Ok(0);
            }

            if self.payload > 0 {
                let wanted = usize::try_from(self.payload)
                    .map_or(buffer.len(), |left| left.min(buffer.len()));
                let buffered = self.end - self.start;
                let read = if buffered > 0 {
                    let read = buffered.min(wanted);

                    buffer[..read].copy_from_slice(&self.input[self.start..][..read]);
                    self.start += read;

                    read
                } else if wanted >= self.input.len() {
                    // A large payload goes straight into the caller's buffer.
                    self.wire.read(&mut buffer[..wanted])?
                } else if self.fill()? == 0 {
                    0
                } else {
                    continue;
                };

                self.payload -= read as u64;

                return Ok(read);
            }

            match self.next_frame()? {
                Some(CLOSE | PING | PONG) => {
                    // Pings restart the socket's read timeout; without this a ping interval
                    // shorter than the timeout would keep a silent server waiting forever.
                    let since = *control_since.get_or_insert_with(Instant::now);

                    if self
                        .wire
                        .read_timeout()
                        .is_some_and(|timeout| since.elapsed() >= timeout)
                    {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                }
                Some(_) => {}
                None => {
                    if self.fill()? == 0 {
                        return Ok(0);
                    }
                }
            }
        }
    }
}

impl<S: Wire> Write for WebSocket<S> {
    /// One call is one binary message; the connection writes each batch of commands in one call.
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if !buffer.is_empty() {
            self.send(BINARY, buffer)?;
        }

        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.wire.flush()
    }
}

impl<S: Wire> Drop for WebSocket<S> {
    fn drop(&mut self) {
        if !self.torn
            && !self.closed
            && self.wire.stop_blocking()
            && self.send(CLOSE, &NORMAL_CLOSURE).is_ok()
        {
            let _ = self.wire.flush();
        }
    }
}

/// Sends the upgrade request on `wire` and checks the answer, all before `deadline`.
pub(crate) fn upgrade<S: Wire>(
    mut wire: S,
    target: &Target,
    token: &str,
    deadline: Instant,
) -> Result<WebSocket<S>, Error> {
    let random = RandomState::new();
    let mut nonce = [0; 16];

    // The key only has to differ between connections; the server's echo of it is the check.
    nonce[..8].copy_from_slice(&random.hash_one(0_u8).to_ne_bytes());
    nonce[8..].copy_from_slice(&random.hash_one(1_u8).to_ne_bytes());

    let key = base64(&nonce);
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\n\
         Authorization: Bearer {token}\r\n\r\n",
        target.path,
        target.host_header(),
    );

    wire.write_all(request.as_bytes())?;
    wire.flush()?;

    let mut received = Vec::with_capacity(512);
    let end = loop {
        if let Some(at) = received.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
            break at + 4;
        }

        if received.len() >= MAX_HEADER_BYTES {
            return Err(Error::Protocol(
                "WebSocket upgrade: the response header is too large".to_owned(),
            ));
        }

        if receive(&mut wire, &mut received, MAX_HEADER_BYTES, deadline)? == 0 {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the server closed the connection during the WebSocket upgrade",
            )));
        }
    };
    let rest = received.split_off(end);
    let header = String::from_utf8_lossy(&received);
    let mut lines = header.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.strip_prefix("HTTP/1.1 "))
        .and_then(|line| line.get(..3))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| Error::Protocol("WebSocket upgrade: not an HTTP response".to_owned()))?;
    let fields: Vec<(&str, &str)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name, value.trim()))
        .collect();
    let field = |wanted: &str| {
        fields
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map(|(_, value)| *value)
    };

    if status != 101 {
        let length = field("Content-Length")
            .and_then(|value| value.parse().ok())
            .unwrap_or(MAX_ERROR_BYTES)
            .min(MAX_ERROR_BYTES);
        let mut body = rest;

        // The status is the news; a body that does not arrive is left out.
        while body.len() < length
            && receive(&mut wire, &mut body, length, deadline).is_ok_and(|read| read > 0)
        {}

        let message = error_field(&String::from_utf8_lossy(&body));

        return Err(match (status, message) {
            (401, Some(message)) => Error::Server(message),
            (401, None) => Error::Server("NOAUTH the WebSocket upgrade was refused".to_owned()),
            (_, message) => Error::Io(io::Error::other(format!(
                "WebSocket upgrade refused with status {status}: {}",
                message.unwrap_or_default()
            ))),
        });
    }

    let has = |name: &str, token: &str| {
        field(name).is_some_and(|value| {
            value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    };

    if !has("Upgrade", "websocket")
        || !has("Connection", "upgrade")
        || field("Sec-WebSocket-Accept") != Some(accept_key(&key).as_str())
    {
        return Err(Error::Protocol(
            "WebSocket upgrade: the server's answer does not match the request".to_owned(),
        ));
    }

    Ok(WebSocket::new(wire, rest))
}

/// Appends what the wire has to `into`, up to `limit` bytes in all.
fn receive(
    wire: &mut impl Wire,
    into: &mut Vec<u8>,
    limit: usize,
    deadline: Instant,
) -> io::Result<usize> {
    let left = deadline.saturating_duration_since(Instant::now());

    if left.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }

    wire.set_read_timeout(Some(left))?;

    let mut chunk = [0; 1024];
    let wanted = chunk.len().min(limit - into.len());
    let read = wire.read(&mut chunk[..wanted])?;

    into.extend_from_slice(&chunk[..read]);

    Ok(read)
}

/// The string value of `error` in the gateway's JSON body.
fn error_field(body: &str) -> Option<String> {
    let (_, after) = body.split_once("\"error\"")?;
    let mut characters = after
        .trim_start()
        .strip_prefix(':')?
        .trim_start()
        .strip_prefix('"')?
        .chars();
    let mut text = String::new();

    loop {
        match characters.next()? {
            '"' => return Some(text),
            '\\' => match characters.next()? {
                'n' => text.push('\n'),
                'r' => text.push('\r'),
                't' => text.push('\t'),
                'u' => {
                    let digits: String = characters.by_ref().take(4).collect();
                    let code = u32::from_str_radix(&digits, 16).ok()?;

                    text.push(char::from_u32(code).unwrap_or(char::REPLACEMENT_CHARACTER));
                }
                other => text.push(other),
            },
            other => text.push(other),
        }
    }
}

#[cfg(test)]
#[path = "websocket_tests.rs"]
mod tests;

use std::cell::Cell;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::Client;

/// Serves `input` in pieces cut at `cuts` and records what is written.
#[derive(Default)]
struct Script {
    input: Vec<u8>,
    at: usize,
    cuts: Vec<usize>,
    written: Vec<u8>,
    timeout: Cell<Option<Duration>>,
}

impl Read for Script {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let end = self
            .cuts
            .iter()
            .copied()
            .find(|cut| *cut > self.at)
            .unwrap_or(self.input.len())
            .min(self.input.len());
        let read = buffer.len().min(end - self.at);

        buffer[..read].copy_from_slice(&self.input[self.at..][..read]);
        self.at += read;

        Ok(read)
    }
}

impl Write for Script {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.written.extend_from_slice(buffer);

        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Wire for Script {
    fn read_timeout(&self) -> Option<Duration> {
        self.timeout.get()
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.timeout.set(timeout);

        Ok(())
    }

    fn stop_blocking(&self) -> bool {
        false
    }
}

fn server_frame(first: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![first];

    match payload.len() {
        length @ 0..126 => out.push(length as u8),
        length @ 126..65536 => {
            out.push(126);
            out.extend((length as u16).to_be_bytes());
        }
        length => {
            out.push(127);
            out.extend((length as u64).to_be_bytes());
        }
    }

    out.extend_from_slice(payload);
    out
}

/// Splits client bytes into `(first byte, mask, unmasked payload)`.
fn client_frames(mut bytes: &[u8]) -> Vec<(u8, [u8; 4], Vec<u8>)> {
    let mut frames = Vec::new();

    while !bytes.is_empty() {
        assert_ne!(bytes[1] & 0x80, 0, "a client frame is masked");

        let (length, at) = match bytes[1] & 0x7f {
            126 => (usize::from(u16::from_be_bytes([bytes[2], bytes[3]])), 4),
            127 => (
                u64::from_be_bytes(bytes[2..10].try_into().unwrap()) as usize,
                10,
            ),
            short => (usize::from(short), 2),
        };
        let mask: [u8; 4] = bytes[at..at + 4].try_into().unwrap();
        let payload = bytes[at + 4..at + 4 + length]
            .iter()
            .zip(mask.iter().cycle())
            .map(|(byte, mask)| byte ^ mask)
            .collect();

        frames.push((bytes[0], mask, payload));
        bytes = &bytes[at + 4 + length..];
    }

    frames
}

fn socket(input: Vec<u8>, cuts: Vec<usize>) -> WebSocket<Script> {
    WebSocket::new(
        Script {
            input,
            cuts,
            ..Script::default()
        },
        Vec::new(),
    )
}

#[test]
fn the_handshake_values_match_the_standard() {
    assert_eq!(
        accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );

    for (input, encoded) in [
        ("", ""),
        ("f", "Zg=="),
        ("fo", "Zm8="),
        ("foo", "Zm9v"),
        ("foob", "Zm9vYg=="),
        ("fooba", "Zm9vYmE="),
        ("foobar", "Zm9vYmFy"),
    ] {
        assert_eq!(base64(input.as_bytes()), encoded);
    }
}

#[test]
fn frames_are_read_wherever_the_bytes_split() {
    let long: Vec<u8> = (0..300).map(|n| n as u8).collect();
    let bytes = [
        server_frame(0x02, b"first "),
        server_frame(0x89, b"hi"),
        server_frame(0x80, b"second "),
        server_frame(0x82, b""),
        server_frame(0x8a, b"late"),
        server_frame(0x82, &long[..125]),
        server_frame(0x82, &long[..126]),
        server_frame(0x82, &long),
        server_frame(0x88, &NORMAL_CLOSURE),
        b"ignored".to_vec(),
    ]
    .concat();
    let expected = [
        b"first second ".as_slice(),
        &long[..125],
        &long[..126],
        &long,
    ]
    .concat();

    for split in 0..bytes.len() {
        let mut socket = socket(bytes.clone(), vec![split]);
        let mut data = Vec::new();

        socket.read_to_end(&mut data).unwrap();
        assert_eq!(data, expected, "{split}");

        let sent = client_frames(&socket.wire.written);
        let sent: Vec<_> = sent
            .iter()
            .map(|(first, _, payload)| (*first, payload.as_slice()))
            .collect();

        assert_eq!(
            sent,
            [(0x8a, b"hi".as_slice()), (0x88, &NORMAL_CLOSURE)],
            "{split}"
        );
    }
}

#[test]
fn a_large_frame_is_handed_over_before_it_ends() {
    let payload = vec![b'x'; 70_000];
    let mut socket = socket(server_frame(0x82, &payload), vec![10_000]);
    let mut buffer = vec![0; 100_000];
    let mut data = Vec::new();

    while data.len() < payload.len() {
        let read = socket.read(&mut buffer).unwrap();

        assert!(read > 0);

        if data.is_empty() {
            assert!(read < 10_000);
        }

        data.extend_from_slice(&buffer[..read]);
    }

    assert_eq!(data, payload);
}

#[test]
fn bad_server_frames_are_protocol_errors() {
    for (bytes, what) in [
        (vec![0x82, 0x81, 0, 0, 0, 0, b'x'], "masked"),
        (server_frame(0x81, b"text"), "text"),
        (server_frame(0xc2, b"x"), "reserved bit"),
        (server_frame(0x80, b"x"), "continues nothing"),
        (server_frame(0x09, b"x"), "fragmented ping"),
        (server_frame(0x89, &[0; 126]), "long ping"),
        (server_frame(0x83, b"x"), "unknown opcode"),
        (
            [server_frame(0x02, b""), server_frame(0x82, b"x")].concat(),
            "message inside a message",
        ),
    ] {
        let error = socket(bytes, Vec::new()).read(&mut [0; 16]).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{what}");
    }
}

#[test]
fn pings_alone_do_not_outlast_the_read_timeout() {
    let mut socket = socket(server_frame(0x89, b"").repeat(2), Vec::new());

    socket.wire.timeout.set(Some(Duration::ZERO));

    let error = socket.read(&mut [0; 16]).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
}

#[test]
fn each_write_is_one_frame_with_its_own_mask() {
    let mut socket = socket(Vec::new(), Vec::new());
    let payloads: Vec<Vec<u8>> = [1, 7, 125, 126, 65_535, 65_536, 200_003]
        .into_iter()
        .map(|length| (0..length).map(|n| (n % 251) as u8).collect())
        .collect();

    for payload in &payloads {
        socket.write_all(payload).unwrap();
    }

    let frames = client_frames(&socket.wire.written);

    assert_eq!(frames.len(), payloads.len());

    for ((first, _, sent), payload) in frames.iter().zip(&payloads) {
        assert_eq!(*first, 0x82);
        assert_eq!(sent, payload);
    }

    let mut masks: Vec<_> = frames.iter().map(|frame| frame.1).collect();

    masks.sort_unstable();
    masks.dedup();
    assert!(masks.len() > 1);
}

#[test]
fn addresses_are_parsed() {
    let parsed = |url: &str| {
        let target = Target::parse(url).unwrap();
        let header = target.host_header();

        (target.secure, header, target.port, target.path)
    };
    let expected =
        |secure, header: &str, port, path: &str| (secure, header.to_owned(), port, path.to_owned());

    assert_eq!(parsed("ws://h"), expected(false, "h", 80, "/ws"));
    assert_eq!(parsed("WSS://h:443/"), expected(true, "h", 443, "/ws"));
    assert_eq!(
        parsed("ws://h:8080/a/b"),
        expected(false, "h:8080", 8080, "/a/b")
    );
    assert_eq!(
        parsed("wss://[::1]:9/x?y=1"),
        expected(true, "[::1]:9", 9, "/x?y=1")
    );
    assert_eq!(
        parsed("ws://[::1]?k=v"),
        expected(false, "[::1]", 80, "/ws?k=v")
    );

    for url in [
        "h:80",
        "http://h",
        "ws://",
        "ws://h#f",
        "ws://u:secret@h",
        "ws://h:0",
        "ws://h:x",
        "ws://[::1",
        "ws://h/a b",
        "ws://h/\r\nX: 1",
    ] {
        match Target::parse(url) {
            Err(Error::Protocol(message)) => assert!(!message.contains("secret")),
            other => panic!("{url:?} gave {other:?}"),
        }
    }
}

#[test]
fn the_token_follows_the_credentials() {
    let token = |username: Option<&str>, password: Option<&str>| {
        super::token(&ClientOptions {
            username: username.map(str::to_owned),
            password: password.map(str::to_owned),
            ..ClientOptions::default()
        })
    };

    assert_eq!(token(None, Some("pw")).unwrap(), "pw");
    assert_eq!(token(Some("u"), Some("p:w")).unwrap(), "u:p:w");
    assert_eq!(token(None, Some("p:w")).unwrap(), "default:p:w");

    for (username, password) in [
        (None, None),
        (Some("u"), None),
        (None, Some("")),
        (None, Some("se cret")),
        (None, Some("secret\r\nX: 1")),
        (Some("ü"), Some("secret")),
    ] {
        match token(username, password) {
            Err(Error::Protocol(message)) => assert!(!message.contains("secret")),
            other => panic!("{username:?} {password:?} gave {other:?}"),
        }
    }
}

fn options(url: String) -> ClientOptions {
    ClientOptions {
        websocket_url: Some(url),
        password: Some("secret".to_owned()),
        connect_timeout: Duration::from_secs(10),
        command_timeout: Some(Duration::from_secs(10)),
        ..ClientOptions::default()
    }
}

#[test]
fn options_that_need_more_than_one_server_are_refused() {
    let url = || "ws://127.0.0.1:1".to_owned();

    for refused in [
        ClientOptions {
            seeds: vec![("a".to_owned(), 1)],
            ..options(url())
        },
        ClientOptions {
            sentinel_master: Some("main".to_owned()),
            ..options(url())
        },
        ClientOptions {
            read_policy: ReadPolicy::PreferReplica,
            ..options(url())
        },
        ClientOptions {
            tls: Some(crate::TlsOptions::default()),
            ..options(url())
        },
        ClientOptions {
            password: None,
            ..options(url())
        },
    ] {
        assert!(matches!(
            Client::connect_with(refused),
            Err(Error::Protocol(_))
        ));
    }
}

#[cfg(not(feature = "tls"))]
#[test]
fn wss_without_the_tls_feature_is_refused_before_connecting() {
    assert!(matches!(
        Client::connect_with(options("wss://127.0.0.1:1".to_owned())),
        Err(Error::Protocol(message)) if message.contains("`tls`")
    ));
}

/// Reads the upgrade request and returns it.
fn read_request(server: &mut TcpStream) -> String {
    let mut request = Vec::new();

    while !request.ends_with(b"\r\n\r\n") {
        let mut byte = [0];

        server.read_exact(&mut byte).unwrap();
        request.push(byte[0]);
    }

    String::from_utf8(request).unwrap()
}

/// Connects a client to a one-connection fake gateway that runs `serve`.
fn against(serve: impl FnOnce(TcpStream, String) + Send + 'static) -> Result<Client, Error> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let mut server = crate::test_support::accept(&listener).0;

        server
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();

        let request = read_request(&mut server);

        serve(server, request);
    });
    let result = Client::connect_with(options(url));

    server.join().unwrap();
    result
}

fn switching(request: &str, accept: Option<&str>) -> Vec<u8> {
    let key = request
        .lines()
        .find_map(|line| line.strip_prefix("Sec-WebSocket-Key: "))
        .unwrap();
    let accept = accept.map_or_else(|| accept_key(key), str::to_owned);

    format!(
        "HTTP/1.1 101 Switching Protocols\r\nconnection: Upgrade\r\nupgrade: websocket\r\n\
         sec-websocket-accept: {accept}\r\n\r\n"
    )
    .into_bytes()
}

#[test]
fn the_request_logs_in_and_the_first_frame_may_come_with_the_response() {
    let mut client = against(|mut server, request| {
        assert!(request.starts_with("GET /ws HTTP/1.1\r\n"), "{request}");
        assert!(request.contains("\r\nAuthorization: Bearer secret\r\n"));
        assert!(request.contains("\r\nSec-WebSocket-Version: 13\r\n"));

        let mut response = switching(&request, None);

        response.extend(server_frame(0x82, b"+PONG\r\n"));
        server.write_all(&response).unwrap();
    })
    .unwrap();

    assert_eq!(client.ping().unwrap(), "PONG");
}

#[test]
fn a_dropped_client_sends_a_close_frame() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let client = against(move |mut server, request| {
        server.write_all(&switching(&request, None)).unwrap();
        sender.send(server).unwrap();
    })
    .unwrap();

    drop(client);

    let mut sent = Vec::new();
    let mut server = receiver.recv_timeout(Duration::from_secs(10)).unwrap();

    server.read_to_end(&mut sent).unwrap();

    let frames = client_frames(&sent);

    assert_eq!(frames.len(), 1);
    assert_eq!(
        (frames[0].0, frames[0].2.as_slice()),
        (0x88, &NORMAL_CLOSURE[..])
    );
}

fn answered(status: &str, body: &str) -> Result<Client, Error> {
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    );

    against(move |mut server, _| server.write_all(response.as_bytes()).unwrap())
}

#[test]
fn a_refused_login_is_a_server_error() {
    let result = answered("401 Unauthorized", r#"{"error":"WRONGPASS \"no\""}"#);

    assert!(matches!(result, Err(Error::Server(message)) if message == "WRONGPASS \"no\""));
}

#[test]
fn another_status_is_a_connection_error() {
    let result = answered("503 Service Unavailable", r#"{"error":"ERR busy"}"#);

    match result {
        Err(Error::Io(error)) => {
            let text = error.to_string();

            assert!(text.contains("503") && text.contains("ERR busy"), "{text}");
        }
        other => panic!("got {:?}", other.map(|_| ())),
    }
}

#[test]
fn a_wrong_accept_value_is_refused() {
    let result = against(|mut server, request| {
        server
            .write_all(&switching(&request, Some("nonsense")))
            .unwrap();
    });

    assert!(matches!(result, Err(Error::Protocol(_))));
}

#[test]
fn an_endless_header_is_refused() {
    let result = against(|mut server, _| {
        // The client stops reading at its limit, so the write may fail.
        let _ = server.write_all(b"HTTP/1.1 101 x\r\n");
        let _ = server.write_all(&vec![b'a'; MAX_HEADER_BYTES]);
    });

    assert!(matches!(result, Err(Error::Protocol(_))));
}

#[test]
fn the_connect_timeout_covers_the_upgrade() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut silent = options(format!("ws://{}", listener.local_addr().unwrap()));

    silent.connect_timeout = Duration::from_millis(200);

    let started = Instant::now();

    assert!(matches!(Client::connect_with(silent), Err(Error::Io(_))));
    assert!(started.elapsed() < Duration::from_secs(5));
}

//! `ruvio gateway` and `http_address` against a real server.
#![cfg(feature = "gateway")]

mod common;

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use common::{Server, test_ports};
use serde_json::{Value, json};

const DEADLINE: Duration = Duration::from_secs(20);

/// One keep-alive HTTP connection.
struct Http(BufReader<TcpStream>);

impl Http {
    fn connect(address: &str) -> std::io::Result<Self> {
        let stream = TcpStream::connect(address)?;

        stream.set_read_timeout(Some(DEADLINE))?;
        stream.set_write_timeout(Some(DEADLINE))?;
        Ok(Self(BufReader::new(stream)))
    }

    fn request(&mut self, head: &str, body: &str) -> std::io::Result<(u16, String)> {
        let request = format!(
            "{head}\r\nHost: gateway\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );

        self.0.get_mut().write_all(request.as_bytes())?;
        let mut line = String::new();

        self.0.read_line(&mut line)?;
        let status = line
            .split(' ')
            .nth(1)
            .and_then(|status| status.parse().ok())
            .ok_or_else(|| std::io::Error::other(format!("no status line: {line:?}")))?;
        let mut length = 0;

        loop {
            line.clear();
            self.0.read_line(&mut line)?;
            let header = line.trim_end().to_ascii_lowercase();

            if header.is_empty() {
                break;
            }
            if let Some(value) = header.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];

        self.0.read_exact(&mut body)?;
        Ok((status, String::from_utf8(body).unwrap()))
    }

    fn post(&mut self, path: &str, headers: &str, body: &Value) -> (u16, Value) {
        let (status, text) = self
            .request(&format!("POST {path} HTTP/1.1{headers}"), &body.to_string())
            .unwrap();

        (status, serde_json::from_str(&text).unwrap())
    }
}

struct Gateway {
    child: Child,
    address: String,
    _ports: test_ports::PortBlock,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Gateway {
    fn start(backend: &str, arguments: &[&str], env: &[(&str, &str)]) -> Self {
        let ports = test_ports::reserve();
        let address = ports.address_at(0).to_string();
        let mut command = Command::new(env!("CARGO_BIN_EXE_ruvio"));

        command
            .args(["gateway", "--address", &address, "--backend", backend])
            .args(arguments)
            .envs(env.iter().copied())
            .stdin(Stdio::null());
        let spawning = test_ports::spawn_lock();
        let child = command.spawn().unwrap();

        drop(spawning);
        let gateway = Self {
            child,
            address,
            _ports: ports,
        };

        wait_for_status(&gateway.address, "/", 200);
        gateway
    }

    fn http(&self) -> Http {
        Http::connect(&self.address).unwrap()
    }
}

fn status_of(address: &str, path: &str) -> Option<u16> {
    Http::connect(address)
        .and_then(|mut http| http.request(&format!("GET {path} HTTP/1.1"), ""))
        .ok()
        .map(|(status, _)| status)
}

fn wait_for_status(address: &str, path: &str, expected: u16) {
    let deadline = Instant::now() + DEADLINE;

    while status_of(address, path) != Some(expected) {
        assert!(
            Instant::now() < deadline,
            "{path} never answered {expected}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// RESP through the gateway, each write in one masked frame.
struct WebSocket(BufReader<TcpStream>);

impl WebSocket {
    fn open(address: &str, headers: &str) -> Result<Self, u16> {
        let mut http = Http::connect(address).unwrap();
        let (status, _) = http
            .request(
                &format!(
                    "GET /ws HTTP/1.1\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\n\
                     Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ=={headers}"
                ),
                "",
            )
            .unwrap();

        if status == 101 {
            Ok(Self(http.0))
        } else {
            Err(status)
        }
    }

    fn send_frame(&mut self, first: u8, payload: &[u8]) {
        let mask = [1, 2, 3, 4];
        let mut frame = vec![first, 0x80 | 127];

        // The longest length form is fine for any payload here; controls need the short one.
        if first & 8 == 0 {
            frame.extend((payload.len() as u64).to_be_bytes());
        } else {
            frame[1] = 0x80 | payload.len() as u8;
        }
        frame.extend(mask);
        frame.extend(payload.iter().zip(mask.iter().cycle()).map(|(b, m)| b ^ m));
        self.0.get_mut().write_all(&frame).unwrap();
    }

    fn send(&mut self, commands: &[&[&str]]) {
        let mut payload = String::new();

        for command in commands {
            payload += &format!("*{}\r\n", command.len());
            for part in *command {
                payload += &format!("${}\r\n{part}\r\n", part.len());
            }
        }
        self.send_frame(0x82, payload.as_bytes());
    }

    fn frame(&mut self) -> (u8, Vec<u8>) {
        let mut header = [0; 2];

        self.0.read_exact(&mut header).unwrap();
        let length = match header[1] {
            126 => {
                let mut length = [0; 2];

                self.0.read_exact(&mut length).unwrap();
                u64::from(u16::from_be_bytes(length))
            }
            127 => {
                let mut length = [0; 8];

                self.0.read_exact(&mut length).unwrap();
                u64::from_be_bytes(length)
            }
            short => u64::from(short),
        };
        let mut payload = vec![0; length as usize];

        self.0.read_exact(&mut payload).unwrap();
        (header[0], payload)
    }

    /// Reads messages until they add up to `expected`.
    fn expect(&mut self, expected: &str) {
        let mut received = Vec::new();

        while received.len() < expected.len() {
            let (first, payload) = self.frame();

            assert_eq!(first, 0x82);
            received.extend(payload);
        }
        assert_eq!(String::from_utf8_lossy(&received), expected);
    }
}

const TOKEN: &str = "\r\nAuthorization: Bearer secret";

#[test]
fn commands_batches_and_transactions_answer_as_json() {
    let server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret"), ("RUVIO_SHARDS", "2")]);
    let gateway = Gateway::start(&server.address, &[], &[]);
    let mut http = gateway.http();
    let base64 = format!("{TOKEN}\r\nUpstash-Encoding: base64");

    for (path, headers, body, expected) in [
        (
            "/",
            TOKEN,
            json!(["SET", "{a}1", "ş\"\n"]),
            (200, json!({"result": "OK"})),
        ),
        (
            "/",
            TOKEN,
            json!(["GET", "{a}1"]),
            (200, json!({"result": "ş\"\n"})),
        ),
        (
            "/",
            &base64,
            json!(["GET", "{a}1"]),
            (200, json!({"result": "xZ8iCg=="})),
        ),
        (
            "/",
            TOKEN,
            json!(["GET", "none"]),
            (200, json!({"result": null})),
        ),
        (
            "/",
            TOKEN,
            json!(["INCRBY", "{a}n", 5]),
            (200, json!({"result": 5})),
        ),
        (
            "/pipeline",
            TOKEN,
            json!([
                ["RPUSH", "{a}l", "x", "y"],
                ["INCR", "{a}1"],
                ["LRANGE", "{a}l", "0", "-1"]
            ]),
            (
                200,
                json!([
                    {"result": 2},
                    {"error": "ERR value is not an integer or out of range"},
                    {"result": ["x", "y"]}
                ]),
            ),
        ),
        ("/pipeline", TOKEN, json!([]), (200, json!([]))),
        (
            "/multi-exec",
            TOKEN,
            json!([["SET", "{a}n", "1"], ["INCR", "{a}n"]]),
            (200, json!([{"result": "OK"}, {"result": 2}])),
        ),
    ] {
        assert_eq!(http.post(path, headers, &body), expected, "{path} {body}");
    }

    // An error is the reply of a single command, and refuses a whole transaction.
    let (status, reply) = http.post("/", TOKEN, &json!(["INCR", "{a}1"]));

    assert_eq!(status, 400);
    assert!(reply["error"].as_str().unwrap().starts_with("ERR "));
    let refused = json!([["SET", "{a}n", "9"], ["GET"]]);

    assert_eq!(http.post("/multi-exec", TOKEN, &refused).0, 400);
    assert_eq!(
        http.post("/", TOKEN, &json!(["GET", "{a}n"])).1,
        json!({"result": "2"})
    );

    assert_eq!(http.request("GET / HTTP/1.1", "").unwrap().0, 200);
    assert_eq!(http.request("GET /health HTTP/1.1", "").unwrap().0, 200);
    assert_eq!(http.request("PUT / HTTP/1.1", "").unwrap().0, 405);
    assert_eq!(http.request("POST /set/a/b HTTP/1.1", "").unwrap().0, 404);
}

#[test]
fn a_request_has_the_rights_of_its_credential() {
    let server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret")]);
    let gateway = Gateway::start(&server.address, &[], &[]);
    let mut http = gateway.http();
    let get = json!(["GET", "app:1"]);

    for headers in [
        "",
        "\r\nAuthorization: Basic secret",
        "\r\nAuthorization: Bearer ",
        "\r\nAuthorization: Bearer wrong",
        "\r\nAuthorization: Bearer default:wrong",
        "\r\nAuthorization: Bearer nobody:secret",
    ] {
        assert_eq!(http.post("/", headers, &get).0, 401, "{headers}");
    }
    assert_eq!(http.post("/", TOKEN, &get).0, 200);

    let mut admin = common::Client::connect(&server.address);

    admin.call(&["AUTH", "secret"]);
    admin.call(&["ACL", "SETUSER", "app", "on", ">pw:1", "~app:*", "+get"]);
    let app = "\r\nAuthorization: Bearer app:pw:1";

    assert_eq!(http.post("/", app, &get), (200, json!({"result": null})));
    for refused in [json!(["GET", "other"]), json!(["SET", "app:1", "x"])] {
        let (status, reply) = http.post("/", app, &refused);

        assert_eq!(status, 400);
        assert!(reply["error"].as_str().unwrap().starts_with("NOPERM"));
    }

    // Nothing is served for a server that has no password.
    let open = Server::start();
    let gateway = Gateway::start(&open.address, &[], &[]);

    assert_eq!(gateway.http().post("/", TOKEN, &get).0, 401);
    assert_eq!(gateway.http().post("/", "", &get).0, 401);
}

#[test]
fn limits_refuse_a_request_before_anything_runs() {
    let server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret")]);
    let gateway = Gateway::start(
        &server.address,
        &[],
        &[
            ("RUVIO_GATEWAY_MAX_BODY_BYTES", "200"),
            ("RUVIO_GATEWAY_MAX_BATCH", "2"),
        ],
    );
    let set = json!(["SET", "k", "1"]);

    for (path, body, status) in [
        ("/", json!(["SET", "k", "x".repeat(300)]), 413),
        ("/pipeline", json!([set, set, set]), 400),
        ("/pipeline", json!([set, ["BLPOP", "l", "0"]]), 400),
        ("/pipeline", json!([set, ["NOPE"]]), 400),
        ("/", json!({"SET": "k"}), 400),
    ] {
        assert_eq!(gateway.http().post(path, TOKEN, &body).0, status, "{body}");
    }
    assert_eq!(
        gateway.http().post("/", TOKEN, &json!(["EXISTS", "k"])).1,
        json!({"result": 0})
    );
}

#[test]
fn requests_at_once_get_their_own_replies() {
    let server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret"), ("RUVIO_SHARDS", "2")]);
    let gateway = Gateway::start(&server.address, &[], &[]);

    std::thread::scope(|scope| {
        for client in 0..16 {
            let mut http = gateway.http();

            scope.spawn(move || {
                for round in 0..50 {
                    // Different sizes, so replies split at every kind of boundary.
                    let value = format!("{client}-{round}-").repeat(1 + client * round);
                    let batch: Vec<Value> = (0..40)
                        .flat_map(|n| {
                            let key = format!("k{client}:{n}");

                            [json!(["SET", key, value]), json!(["GET", key])]
                        })
                        .collect();
                    let (status, replies) = http.post("/pipeline", TOKEN, &batch.into());

                    assert_eq!(status, 200);
                    for pair in replies.as_array().unwrap().chunks(2) {
                        assert_eq!(pair, [json!({"result": "OK"}), json!({"result": value})]);
                    }
                }
            });
        }
    });
}

#[test]
fn a_lost_or_silent_server_is_reported() {
    // Accepts logins; then closes on the first connection and stays silent on the next.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let backend = silent.local_addr().unwrap().to_string();
    let gateway = Gateway::start(
        &backend,
        &[],
        &[
            ("RUVIO_GATEWAY_TIMEOUT_MS", "1000"),
            ("RUVIO_GATEWAY_CONNECTIONS", "1"),
        ],
    );
    let server = std::thread::spawn(move || {
        let mut buffer = [0; 1024];
        let (mut first, _) = silent.accept().unwrap();

        assert!(first.read(&mut buffer).unwrap() > 0);
        first.write_all(b"+OK\r\n").unwrap();
        assert!(first.read(&mut buffer).unwrap() > 0);
        drop(first);
        let (mut second, _) = silent.accept().unwrap();

        assert!(second.read(&mut buffer).unwrap() > 0);
        second.write_all(b"+OK\r\n").unwrap();
        // Until the gateway gives the connection up.
        while second.read(&mut buffer).is_ok_and(|read| read > 0) {}
    });
    let mut http = gateway.http();
    let incr = json!(["INCR", "k"]);

    assert_eq!(http.post("/", TOKEN, &incr).0, 502);
    assert_eq!(http.post("/", TOKEN, &incr).0, 504);
    server.join().unwrap();
    assert_eq!(http.post("/", TOKEN, &incr).0, 503);
    assert_eq!(http.request("GET /health HTTP/1.1", "").unwrap().0, 503);
}

#[test]
fn the_gateway_survives_a_server_restart() {
    let mut server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret")]);
    let gateway = Gateway::start(&server.address, &[], &[]);
    let mut http = gateway.http();
    let ping = json!(["PING"]);

    assert_eq!(http.post("/", TOKEN, &ping).1, json!({"result": "PONG"}));
    server.restart();
    let deadline = Instant::now() + DEADLINE;

    while http.post("/", TOKEN, &ping).0 != 200 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn http_address_runs_a_gateway_that_ends_with_the_server() {
    let mut server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret")]);
    let http = server.ports().address_at(8).to_string();

    server.set_env("RUVIO_HTTP_ADDR", &http);
    server.restart();
    wait_for_status(&http, "/health", 200);
    let mut client = Http::connect(&http).unwrap();

    assert_eq!(
        client.post("/", TOKEN, &json!(["SET", "k", "v"])),
        (200, json!({"result": "OK"}))
    );

    // A killed server cannot stop the gateway; the gateway notices by itself.
    server.stop();
    let deadline = Instant::now() + DEADLINE;

    while TcpStream::connect(&http).is_ok() {
        assert!(Instant::now() < deadline, "the gateway outlived its server");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn the_gateway_reaches_a_tls_server() {
    let dir = tempfile::tempdir().unwrap();
    let pair = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));

    std::fs::write(&cert, pair.cert.pem()).unwrap();
    std::fs::write(&key, pair.signing_key.serialize_pem()).unwrap();
    let ports = test_ports::reserve();
    let mut command = Command::new(env!("CARGO_BIN_EXE_ruvio"));

    command
        .current_dir(dir.path())
        .arg("--config")
        .arg(dir.path().join("ruvio.toml"))
        .args(["--address", &ports.address_at(0).to_string()])
        .args(["--requirepass", "secret", "--tls-cert"])
        .arg(&cert)
        .arg("--tls-key")
        .arg(&key)
        .stdin(Stdio::null());
    let spawning = test_ports::spawn_lock();
    let server = Gateway {
        child: command.spawn().unwrap(),
        address: String::new(),
        _ports: ports,
    };

    drop(spawning);
    let backend = format!("localhost:{}", server._ports.port());
    let gateway = Gateway::start(&backend, &["--backend-ca", cert.to_str().unwrap()], &[]);

    wait_for_status(&gateway.address, "/health", 200);
    assert_eq!(
        gateway.http().post("/", TOKEN, &json!(["PING"])).1,
        json!({"result": "PONG"})
    );
}

#[test]
fn a_websocket_is_a_server_connection_of_its_own() {
    let server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret")]);
    let gateway = Gateway::start(&server.address, &[], &[]);
    let mut first = WebSocket::open(&gateway.address, TOKEN).ok().unwrap();
    let mut second = WebSocket::open(&gateway.address, TOKEN).ok().unwrap();

    first.send(&[&["SET", "k", "1"], &["MULTI"], &["INCR", "k"], &["EXEC"]]);
    first.expect("+OK\r\n+OK\r\n+QUEUED\r\n*1\r\n:2\r\n");
    first.send(&[&["SELECT", "1"], &["EXISTS", "k"]]);
    first.expect("+OK\r\n:0\r\n");
    second.send(&[&["EXISTS", "k"]]);
    second.expect(":1\r\n");

    first.send(&[&["SELECT", "0"], &["BLPOP", "jobs", "15"]]);
    first.expect("+OK\r\n");
    second.send(&[&["RPUSH", "jobs", "one"]]);
    second.expect(":1\r\n");
    first.expect("*2\r\n$4\r\njobs\r\n$3\r\none\r\n");

    first.send(&[&["SUBSCRIBE", "news"]]);
    first.expect("*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
    second.send(&[&["PUBLISH", "news", "hello"]]);
    second.expect(":1\r\n");
    first.expect("*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\nhello\r\n");

    let large = "v".repeat(300_000);

    second.send(&[&["SET", "large", &large], &["GET", "large"]]);
    second.expect(&format!("+OK\r\n$300000\r\n{large}\r\n"));

    second.send_frame(0x89, b"there?");
    assert_eq!(second.frame(), (0x8a, b"there?".to_vec()));
    second.send_frame(0x88, &1000_u16.to_be_bytes());
    assert_eq!(second.frame(), (0x88, 1000_u16.to_be_bytes().to_vec()));
}

#[test]
fn a_websocket_needs_a_credential_and_a_free_place() {
    let server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret")]);
    let gateway = Gateway::start(
        &server.address,
        &[],
        &[("RUVIO_GATEWAY_MAX_WEBSOCKETS", "1")],
    );
    let open = |headers| WebSocket::open(&gateway.address, headers);

    assert_eq!(open("").err(), Some(401));
    assert_eq!(open("\r\nAuthorization: Bearer wrong").err(), Some(401));
    assert_eq!(status_of(&gateway.address, "/ws"), Some(426));
    let held = open(TOKEN).ok().unwrap();

    assert_eq!(open(TOKEN).err(), Some(503));
    drop(held);
    let deadline = Instant::now() + DEADLINE;

    while open(TOKEN).is_err() {
        assert!(Instant::now() < deadline, "the place never became free");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_websocket_to_a_server_without_a_password_is_refused() {
    let server = Server::start();
    let gateway = Gateway::start(&server.address, &[], &[]);

    assert_eq!(WebSocket::open(&gateway.address, TOKEN).err(), Some(401));
}

#[test]
fn a_websocket_closes_with_its_server() {
    let server = Server::start_with(&[("RUVIO_REQUIREPASS", "secret")]);
    let gateway = Gateway::start(&server.address, &[], &[]);
    let mut socket = WebSocket::open(&gateway.address, TOKEN).ok().unwrap();

    drop(server);
    assert_eq!(socket.frame(), (0x88, 1001_u16.to_be_bytes().to_vec()));
}

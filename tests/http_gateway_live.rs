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

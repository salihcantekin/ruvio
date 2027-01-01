//! The client over the HTTP gateway's WebSocket, against the server `scripts/run_with_servers.sh`
//! starts (`RUVIO_WS_URL`, `RUVIO_WSS_URL`, `RUVIO_WS_PASSWORD`, `RUVIO_TLS_CA`). Without them the
//! tests return early, like the other live tests. Each test uses its own keys.

use std::thread;
use std::time::{Duration, Instant};

use ruvio_client::{Client, ClientOptions, Error, RespValue};

const DEADLINE: Duration = Duration::from_secs(10);

fn options() -> Option<ClientOptions> {
    Some(ClientOptions {
        websocket_url: Some(std::env::var("RUVIO_WS_URL").ok()?),
        password: Some(std::env::var("RUVIO_WS_PASSWORD").ok()?),
        command_timeout: Some(DEADLINE),
        ..ClientOptions::default()
    })
}

fn connect() -> Option<Client> {
    Some(Client::connect_with(options()?).unwrap())
}

#[test]
fn commands_and_pipelines_run_with_the_default_options() {
    let Some(mut client) = connect() else { return };

    // Discovery is on by default and is not asked for here.
    assert!(!client.is_cluster());
    client.set("ws:key", "value").unwrap();
    assert_eq!(
        client.get_string("ws:key").unwrap().as_deref(),
        Some("value")
    );

    let replies = client
        .execute_many(&[
            &["SET", "ws:pipe", "1"],
            &["INCR", "ws:pipe"],
            &["GET", "ws:pipe"],
        ])
        .unwrap();

    assert_eq!(replies.len(), 3);
    assert_eq!(replies[2], RespValue::Bulk(b"2".to_vec()));
}

#[test]
fn a_large_value_goes_both_ways() {
    let Some(mut client) = connect() else { return };
    let value: String = (0..300_000)
        .map(|n| char::from(b'a' + (n % 26) as u8))
        .collect();

    client.set("ws:big", &value).unwrap();
    assert_eq!(
        client.get_string("ws:big").unwrap().as_deref(),
        Some(value.as_str())
    );
}

#[test]
fn a_transaction_runs_on_the_one_connection() {
    let Some(mut client) = connect() else { return };

    client.set("ws:tx", "1").unwrap();
    client.multi().unwrap();
    client.execute(&["INCR", "ws:tx"]).unwrap();

    assert_eq!(client.exec().unwrap(), Some(vec![RespValue::Integer(2)]));
}

#[test]
fn a_blocking_pop_gets_a_push_from_another_connection() {
    let Some(mut consumer) = connect() else {
        return;
    };
    let mut producer = connect().unwrap();

    consumer.del(&["ws:queue", "ws:waiting"]).unwrap();

    // One write carries both commands, so the pop is on the server once the mark is visible.
    let popping = thread::spawn(move || {
        consumer
            .execute_many(&[&["SET", "ws:waiting", "1"], &["BLPOP", "ws:queue", "10"]])
            .unwrap()
    });
    let deadline = Instant::now() + DEADLINE;

    while producer.get("ws:waiting").unwrap().is_none() {
        assert!(Instant::now() < deadline, "the pop was never sent");
        thread::sleep(Duration::from_millis(5));
    }

    producer.rpush("ws:queue", &["job"]).unwrap();

    assert_eq!(
        popping.join().unwrap()[1],
        RespValue::Array(vec![
            RespValue::Bulk(b"ws:queue".to_vec()),
            RespValue::Bulk(b"job".to_vec()),
        ])
    );
}

#[test]
fn messages_reach_a_subscriber() {
    let Some(mut publisher) = connect() else {
        return;
    };
    let mut subscriber = publisher.subscriber().unwrap();

    subscriber.set_read_timeout(Some(DEADLINE)).unwrap();
    subscriber.subscribe(&["ws:news"]).unwrap();
    assert_eq!(publisher.publish("ws:news", "hello").unwrap(), 1);

    let message = subscriber.read_message().unwrap();
    let parts = message.as_array().unwrap();

    assert_eq!(parts[2], RespValue::Bulk(b"hello".to_vec()));
}

#[test]
fn a_wrong_password_is_the_server_error_auth_gives() {
    let Some(mut options) = options() else { return };

    options.password = Some("not-the-password".to_owned());

    match Client::connect_with(options) {
        Err(Error::Server(message)) => assert!(message.starts_with("WRONGPASS"), "{message}"),
        other => panic!("got {:?}", other.map(|_| ())),
    }
}

#[test]
fn select_is_sent_and_kept() {
    let Some(mut options) = options() else { return };

    options.database = 5;

    let mut five = Client::connect_with(options).unwrap();
    let mut zero = connect().unwrap();

    five.set("ws:select", "five").unwrap();
    assert_eq!(zero.get("ws:select").unwrap(), None);
    zero.select(5).unwrap();
    assert_eq!(
        zero.get_string("ws:select").unwrap().as_deref(),
        Some("five")
    );
}

#[test]
fn a_killed_connection_is_opened_again() {
    let Some(mut options) = options() else { return };

    options.database = 6;

    let mut client = Client::connect_with(options).unwrap();
    let mut killer = connect().unwrap();

    client.set("ws:reconnect", "still there").unwrap();

    let RespValue::Integer(id) = client.execute(&["CLIENT", "ID"]).unwrap() else {
        panic!("CLIENT ID is an integer");
    };

    killer
        .execute(&["CLIENT", "KILL", "ID", &id.to_string()])
        .unwrap();

    let deadline = Instant::now() + DEADLINE;

    // The command that finds the drop fails; it is never sent again.
    loop {
        match client.ping() {
            Err(Error::Io(_)) => break,
            Ok(_) => assert!(Instant::now() < deadline, "the kill never arrived"),
            Err(error) => panic!("unexpected error: {error}"),
        }

        thread::sleep(Duration::from_millis(5));
    }

    // The new connection has logged in and selected the database again.
    assert_eq!(
        client.get_string("ws:reconnect").unwrap().as_deref(),
        Some("still there")
    );
}

#[cfg(feature = "tls")]
fn secure() -> Option<ClientOptions> {
    let mut options = options()?;

    options.websocket_url = Some(std::env::var("RUVIO_WSS_URL").ok()?);
    Some(options)
}

#[cfg(feature = "tls")]
#[test]
fn wss_trusts_the_given_ca() {
    let Some(mut options) = secure() else { return };

    options.tls = Some(ruvio_client::TlsOptions {
        ca_pem: Some(std::fs::read(std::env::var("RUVIO_TLS_CA").unwrap()).unwrap()),
        ..ruvio_client::TlsOptions::default()
    });

    let mut client = Client::connect_with(options).unwrap();
    let value = "x".repeat(300_000);

    client.set("ws:secure", &value).unwrap();
    assert_eq!(
        client.get_string("ws:secure").unwrap().as_deref(),
        Some(value.as_str())
    );
}

#[cfg(feature = "tls")]
#[test]
fn wss_without_the_ca_is_refused() {
    let Some(options) = secure() else { return };

    match Client::connect_with(options) {
        Err(Error::Io(error)) => assert!(
            error.to_string().to_lowercase().contains("certificate"),
            "unexpected error: {error}"
        ),
        other => panic!("expected a certificate error, got {:?}", other.map(|_| ())),
    }
}

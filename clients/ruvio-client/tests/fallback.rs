//! `with_fallback` against a real socket. The live half runs when `RUVIO_TEST_ADDR` is set.

use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use ruvio_client::{Client, Error, with_fallback};

#[test]
fn a_server_that_drops_the_connection_reaches_the_fallback() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            drop(stream);
        }
    });

    let value = with_fallback(
        || {
            let mut client = Client::connect_addr(address, 0)?;
            client.set_read_timeout(Some(Duration::from_secs(10)))?;
            client.get_string("key")
        },
        |error| {
            assert!(error.is_outage());
            Ok(Some("fallback".to_owned()))
        },
    );

    assert_eq!(value.unwrap().as_deref(), Some("fallback"));
}

#[test]
fn a_wrongtype_reply_reaches_the_caller() {
    let Some(address) = std::env::var("RUVIO_TEST_ADDR")
        .ok()
        .and_then(|value| value.parse::<SocketAddr>().ok())
    else {
        return;
    };
    let mut client = Client::connect_addr(address, 3).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    client.del(&["fallback:list"]).unwrap();
    client.rpush("fallback:list", &["a"]).unwrap();

    let result = with_fallback(
        || client.get_string("fallback:list"),
        |_| panic!("WRONGTYPE is not an outage"),
    );

    assert!(matches!(result, Err(Error::Server(message)) if message.starts_with("WRONGTYPE")));
    client.del(&["fallback:list"]).unwrap();
}

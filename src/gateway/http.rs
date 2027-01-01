//! The HTTP side: routes, limits and status codes.

use std::{io, sync::Arc, time::Duration};

use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{
        ALLOW, AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_TYPE, HeaderMap, HeaderValue,
        SEC_WEBSOCKET_ACCEPT, UPGRADE,
    },
};
use hyper_util::rt::TokioIo;
use tokio::{
    sync::{Semaphore, watch},
    time::timeout,
};

use super::{
    GatewayConfig,
    backend::{Backend, Failure},
    json, websocket,
};
use crate::protocol::ProtocolLimits;

type Reply = Response<Full<Bytes>>;

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    Single,
    Pipeline,
    Transaction,
}

pub(super) struct Gateway {
    backend: Backend,
    requests: Semaphore,
    health: Semaphore,
    websockets: Arc<Semaphore>,
    stop_websockets: watch::Receiver<bool>,
    limits: ProtocolLimits,
    max_body_bytes: usize,
    max_batch: usize,
    timeout: Duration,
}

impl Gateway {
    pub(super) fn new(
        config: &GatewayConfig,
        stop_websockets: watch::Receiver<bool>,
    ) -> io::Result<Self> {
        // The body limit is the bound here; the server applies its own limits again.
        let bytes = config.max_body_bytes.saturating_mul(2);

        Ok(Self {
            backend: Backend::new(config)?,
            requests: Semaphore::new(config.max_requests),
            health: Semaphore::new(1),
            websockets: Arc::new(Semaphore::new(config.max_websockets)),
            stop_websockets,
            limits: ProtocolLimits {
                max_arguments: config.max_body_bytes,
                max_key_bytes: bytes,
                max_value_bytes: bytes,
                max_command_bytes: usize::MAX,
                ..ProtocolLimits::default()
            },
            max_body_bytes: config.max_body_bytes,
            max_batch: config.max_batch,
            timeout: config.timeout,
        })
    }

    pub(super) async fn handle(&self, request: Request<Incoming>) -> Reply {
        let shape = match request.uri().path() {
            "/ws" => return self.websocket(request).await,
            "/health" => return self.health(request.method()).await,
            "/" => Shape::Single,
            "/pipeline" => Shape::Pipeline,
            "/multi-exec" => Shape::Transaction,
            _ => return failure(StatusCode::NOT_FOUND, "ERR no such path"),
        };

        if request.method() != Method::POST {
            // Platforms ping `/` to see whether the container is up.
            if shape == Shape::Single && matches!(*request.method(), Method::GET | Method::HEAD) {
                return text(StatusCode::OK, "ruvio http gateway\n");
            }
            return not_allowed("POST");
        }
        let Some(token) = bearer(request.headers()).map(str::to_owned) else {
            return no_token();
        };
        let Ok(_permit) = self.requests.try_acquire() else {
            return failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "ERR too many requests at once",
            );
        };

        // Logged in before the body is read: a stranger's body costs nothing.
        let connection = match self.backend.connection(&token).await {
            Ok(connection) => connection,
            Err(failure) => return refused(failure),
        };
        let base64 = request
            .headers()
            .get("upstash-encoding")
            .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"base64"));
        let body = Limited::new(request.into_body(), self.max_body_bytes).collect();
        let body = match timeout(self.timeout, body).await {
            Ok(Ok(body)) => body.to_bytes(),
            Ok(Err(error)) if error.is::<LengthLimitError>() => {
                return failure(StatusCode::PAYLOAD_TOO_LARGE, "ERR the body is too large");
            }
            Ok(Err(_)) => return failure(StatusCode::BAD_REQUEST, "ERR the body broke off"),
            Err(_) => return failure(StatusCode::REQUEST_TIMEOUT, "ERR the body came too slowly"),
        };
        let (frames, replies) = match self.encode(&body, shape) {
            Ok(encoded) => encoded,
            Err(message) => return failure(StatusCode::BAD_REQUEST, &message),
        };

        drop(body);
        if replies == 0 {
            return json_reply(StatusCode::OK, b"[]".to_vec());
        }
        match timeout(self.timeout, connection.call(frames, replies)).await {
            Ok(Some(frames)) => render(&frames, replies, shape, base64),
            Ok(None) => failure(
                StatusCode::BAD_GATEWAY,
                "ERR lost the connection to the server; the command may have run",
            ),
            Err(_) => {
                connection.abort();
                failure(
                    StatusCode::GATEWAY_TIMEOUT,
                    "ERR the server did not answer in time; the command may have run",
                )
            }
        }
    }

    /// The RESP frames of the body and how many replies they get. One bad command refuses the
    /// whole batch before any of it is sent.
    fn encode(&self, body: &[u8], shape: Shape) -> Result<(Vec<u8>, usize), String> {
        let bad = |error: serde_json::Error| format!("ERR bad request body: {error}");
        let mut frames = Vec::with_capacity(body.len() + 64);

        if shape == Shape::Single {
            let command: Vec<json::Argument> = serde_json::from_slice(body).map_err(bad)?;

            json::encode(&mut frames, &command, self.limits)?;
            return Ok((frames, 1));
        }
        let commands: Vec<Vec<json::Argument>> = serde_json::from_slice(body).map_err(bad)?;

        if commands.len() > self.max_batch {
            return Err(format!(
                "ERR more than {} commands in one request",
                self.max_batch
            ));
        }
        if commands.is_empty() {
            return Ok((frames, 0));
        }
        if shape == Shape::Transaction {
            frames.extend_from_slice(b"*1\r\n$5\r\nMULTI\r\n");
        }
        for command in &commands {
            json::encode(&mut frames, command, self.limits)?;
        }
        if shape == Shape::Transaction {
            frames.extend_from_slice(b"*1\r\n$4\r\nEXEC\r\n");

            return Ok((frames, commands.len() + 2));
        }

        Ok((frames, commands.len()))
    }

    /// Turns the connection into a RESP connection to the server, logged in with the token.
    async fn websocket(&self, mut request: Request<Incoming>) -> Reply {
        if request.method() != Method::GET {
            return not_allowed("GET");
        }
        let Some(accept) = websocket::accept(request.headers()) else {
            let mut reply = failure(
                StatusCode::UPGRADE_REQUIRED,
                "ERR this path takes a WebSocket of version 13",
            );

            reply
                .headers_mut()
                .insert(UPGRADE, HeaderValue::from_static("websocket"));
            return reply;
        };
        let Some(token) = bearer(request.headers()).map(str::to_owned) else {
            return no_token();
        };
        let Ok(permit) = Arc::clone(&self.websockets).try_acquire_owned() else {
            return failure(StatusCode::SERVICE_UNAVAILABLE, "ERR too many WebSockets");
        };
        // Nothing of a stranger reaches the server: it sees only connections that logged in.
        let server = match self.backend.dedicated(&token).await {
            Ok(server) => server,
            Err(failure) => return refused(failure),
        };
        let upgrade = hyper::upgrade::on(&mut request);
        let stop = self.stop_websockets.clone();

        tokio::spawn(async move {
            let _permit = permit;

            if let Ok(client) = upgrade.await {
                websocket::relay(TokioIo::new(client), server, stop, websocket::PING_INTERVAL)
                    .await;
            }
        });

        Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "websocket")
            .header(SEC_WEBSOCKET_ACCEPT, accept)
            .body(Full::default())
            .expect("valid headers")
    }

    /// Returns once no WebSocket is open; none can open after it.
    pub(super) async fn websockets_closed(&self, limit: usize) {
        let _ = self
            .websockets
            .acquire_many(u32::try_from(limit).unwrap_or(u32::MAX))
            .await;
    }

    async fn health(&self, method: &Method) -> Reply {
        if !matches!(*method, Method::GET | Method::HEAD) {
            return not_allowed("GET, HEAD");
        }
        // One probe at a time: the path needs no credential.
        let _permit = self.health.acquire().await.expect("never closed");

        if self.backend.answers().await {
            text(StatusCode::OK, "ok\n")
        } else {
            text(StatusCode::SERVICE_UNAVAILABLE, "server unreachable\n")
        }
    }
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();

    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

fn render(mut frames: &[u8], replies: usize, shape: Shape, base64: bool) -> Reply {
    let mut body = Vec::with_capacity(frames.len() + 16 * replies);

    match shape {
        Shape::Single => {
            let status = match json::error_of(frames) {
                Some(_) => StatusCode::BAD_REQUEST,
                None => StatusCode::OK,
            };

            json::write_reply(&mut body, frames, base64);
            return json_reply(status, body);
        }
        Shape::Pipeline => write_replies(&mut body, frames, replies, base64),
        Shape::Transaction => {
            // `MULTI` and one `QUEUED` per command. The first refusal says why `EXEC` fails.
            let mut refused = None;

            for _ in 1..replies {
                let frame = json::take_frame(&mut frames);

                refused = refused.or_else(|| json::error_of(frame));
            }
            if let Some(message) = refused.or_else(|| json::error_of(frames)) {
                return failure(StatusCode::BAD_REQUEST, message);
            }
            let results = frames
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(&frames[..0], |line| &frames[line + 1..]);

            write_replies(&mut body, results, replies - 2, base64);
        }
    }

    json_reply(StatusCode::OK, body)
}

fn write_replies(body: &mut Vec<u8>, mut frames: &[u8], count: usize, base64: bool) {
    body.push(b'[');
    for index in 0..count {
        if index > 0 {
            body.push(b',');
        }
        json::write_reply(body, json::take_frame(&mut frames), base64);
    }
    body.push(b']');
}

fn no_token() -> Reply {
    failure(
        StatusCode::UNAUTHORIZED,
        "NOAUTH send the password as `Authorization: Bearer <password>` or `<user>:<password>`",
    )
}

fn refused(reason: Failure) -> Reply {
    match reason {
        Failure::Denied(message) => failure(StatusCode::UNAUTHORIZED, &message),
        Failure::Unreachable(error) => {
            tracing::debug!(%error, "backend unreachable");
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "ERR the server cannot be reached",
            )
        }
    }
}

fn failure(status: StatusCode, message: &str) -> Reply {
    let mut body = Vec::new();

    json::write_error(&mut body, message);
    json_reply(status, body)
}

fn not_allowed(methods: &'static str) -> Reply {
    let mut reply = failure(StatusCode::METHOD_NOT_ALLOWED, "ERR method not allowed");

    reply
        .headers_mut()
        .insert(ALLOW, HeaderValue::from_static(methods));
    reply
}

fn json_reply(status: StatusCode, body: Vec<u8>) -> Reply {
    reply(status, "application/json", body.into())
}

fn text(status: StatusCode, body: &'static str) -> Reply {
    reply(status, "text/plain", Bytes::from_static(body.as_bytes()))
}

fn reply(status: StatusCode, content_type: &'static str, body: Bytes) -> Reply {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .header(CACHE_CONTROL, "no-store")
        .body(Full::new(body))
        .expect("static headers")
}

//! RESP connections to the server, shared by the requests of one credential.

use std::{
    collections::{HashMap, VecDeque},
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf},
    net::TcpStream,
    sync::{Notify, Semaphore, mpsc, oneshot},
    task::JoinHandle,
};

use super::{GatewayConfig, json};
use crate::tls::TlsDialer;

/// A connection is replaced after this long, so a changed password or a deleted ACL user
/// stops working over HTTP within it.
const CONNECTION_LIFETIME: Duration = Duration::from_secs(60);
const OPEN_TIMEOUT: Duration = Duration::from_secs(5);
/// Credentials with open connections; the one unused longest makes room.
const MAX_CREDENTIALS: usize = 64;
/// Logins of credentials not seen before that run at once. Bounds password guessing.
const MAX_NEW_LOGINS: usize = 16;
/// Commands written in one go.
const WRITE_BATCH_BYTES: usize = 64 * 1024;
const READ_BYTES: usize = 64 * 1024;

pub(super) enum Failure {
    /// The server refused the credential; its words.
    Denied(String),
    Unreachable(io::Error),
}

pub(super) trait Socket: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Socket for T {}
pub(super) type BoxedSocket = Box<dyn Socket>;

struct Job {
    frames: Vec<u8>,
    replies: usize,
    done: oneshot::Sender<Vec<u8>>,
}

struct Waiting {
    replies: usize,
    done: oneshot::Sender<Vec<u8>>,
}

pub(super) struct Connection {
    jobs: mpsc::UnboundedSender<Job>,
    opened: Instant,
    abort: Arc<Notify>,
}

impl Connection {
    fn usable(&self) -> bool {
        !self.jobs.is_closed() && self.opened.elapsed() < CONNECTION_LIFETIME
    }

    /// Sends complete frames and returns their `replies` replies, one after the other. `None`
    /// when the connection ended first: the server may or may not have run them.
    pub(super) async fn call(&self, frames: Vec<u8>, replies: usize) -> Option<Vec<u8>> {
        let (done, answer) = oneshot::channel();

        self.jobs
            .send(Job {
                frames,
                replies,
                done,
            })
            .ok()?;
        answer.await.ok()
    }

    /// Ends the connection. For a server that stopped answering: replies come in order, so
    /// everything sent later waits behind the one that is late.
    pub(super) fn abort(&self) {
        self.abort.notify_one();
    }
}

struct Pool {
    slots: Box<[tokio::sync::Mutex<Option<Arc<Connection>>>]>,
    next: AtomicUsize,
    used: Mutex<Instant>,
}

pub(super) struct Backend {
    address: String,
    dialer: Option<TlsDialer>,
    connections: usize,
    pools: Mutex<HashMap<[u8; 32], Arc<Pool>>>,
    new_logins: Semaphore,
}

impl Backend {
    pub(super) fn new(config: &GatewayConfig) -> io::Result<Self> {
        let dialer = match &config.backend_ca {
            Some(ca) => Some(TlsDialer::load(ca.clone(), None)?),
            None => None,
        };

        Ok(Self {
            address: config.backend.clone(),
            dialer,
            connections: config.connections,
            pools: Mutex::new(HashMap::new()),
            new_logins: Semaphore::new(MAX_NEW_LOGINS),
        })
    }

    /// A connection logged in with `token`: a password, or `user:password`.
    pub(super) async fn connection(&self, token: &str) -> Result<Arc<Connection>, Failure> {
        // Looked up by digest, so the time of a lookup says nothing about a valid token.
        let key = *blake3::hash(token.as_bytes()).as_bytes();

        if let Some(pool) = self.pool(&key) {
            return self.pooled(&pool, &key, token).await;
        }
        let _permit = self.new_logins.acquire().await.expect("never closed");

        // Another request may have logged in while this one waited.
        if let Some(pool) = self.pool(&key) {
            return self.pooled(&pool, &key, token).await;
        }
        let connection = Arc::new(self.open(token).await?);
        let pool = self.add_pool(key);

        *pool.slots[0].lock().await = Some(Arc::clone(&connection));
        Ok(connection)
    }

    fn pool(&self, key: &[u8; 32]) -> Option<Arc<Pool>> {
        let pool = self.pools.lock().expect("pools").get(key).cloned()?;

        *pool.used.lock().expect("used") = Instant::now();
        Some(pool)
    }

    fn add_pool(&self, key: [u8; 32]) -> Arc<Pool> {
        let mut pools = self.pools.lock().expect("pools");

        if pools.len() >= MAX_CREDENTIALS && !pools.contains_key(&key) {
            let oldest = pools
                .iter()
                .min_by_key(|(_, pool)| *pool.used.lock().expect("used"))
                .map(|(key, _)| *key);

            if let Some(oldest) = oldest {
                pools.remove(&oldest);
            }
        }

        Arc::clone(pools.entry(key).or_insert_with(|| {
            Arc::new(Pool {
                slots: (0..self.connections).map(|_| Default::default()).collect(),
                next: AtomicUsize::new(1),
                used: Mutex::new(Instant::now()),
            })
        }))
    }

    async fn pooled(
        &self,
        pool: &Pool,
        key: &[u8; 32],
        token: &str,
    ) -> Result<Arc<Connection>, Failure> {
        let index = pool.next.fetch_add(1, Ordering::Relaxed) % pool.slots.len();
        let mut slot = pool.slots[index].lock().await;

        if let Some(connection) = slot.as_ref().filter(|connection| connection.usable()) {
            return Ok(Arc::clone(connection));
        }

        match self.open(token).await {
            Ok(connection) => {
                let connection = Arc::new(connection);

                *slot = Some(Arc::clone(&connection));
                Ok(connection)
            }
            Err(failure) => {
                if matches!(failure, Failure::Denied(_)) {
                    self.pools.lock().expect("pools").remove(key);
                }
                Err(failure)
            }
        }
    }

    async fn open(&self, token: &str) -> Result<Connection, Failure> {
        self.logged_in(token).await.map(start)
    }

    /// A connection of its own for one WebSocket.
    pub(super) async fn dedicated(&self, token: &str) -> Result<BoxedSocket, Failure> {
        let _permit = self.new_logins.acquire().await.expect("never closed");

        self.logged_in(token).await
    }

    async fn logged_in(&self, token: &str) -> Result<BoxedSocket, Failure> {
        let login = async {
            let mut socket = self.dial().await.map_err(Failure::Unreachable)?;

            log_in(&mut socket, token).await?;
            Ok(socket)
        };

        tokio::time::timeout(OPEN_TIMEOUT, login)
            .await
            .unwrap_or_else(|_| Err(Failure::Unreachable(io::ErrorKind::TimedOut.into())))
    }

    async fn dial(&self) -> io::Result<BoxedSocket> {
        let stream = TcpStream::connect(&self.address).await?;

        stream.set_nodelay(true)?;
        let Some(dialer) = &self.dialer else {
            return Ok(Box::new(stream));
        };
        let host = self
            .address
            .rsplit_once(':')
            .map_or(self.address.as_str(), |(host, _)| host)
            .trim_start_matches('[')
            .trim_end_matches(']');
        let name = rustls::pki_types::ServerName::try_from(host.to_owned())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let connector = tokio_rustls::TlsConnector::from(dialer.current_config()?);

        Ok(Box::new(connector.connect(name, stream).await?))
    }

    /// Whether the server answers at all, a `NOAUTH` included.
    pub(super) async fn answers(&self) -> bool {
        let probe = async {
            let mut socket = self.dial().await?;

            exchange(&mut socket, b"*1\r\n$4\r\nPING\r\n").await
        };

        matches!(
            tokio::time::timeout(OPEN_TIMEOUT, probe).await,
            Ok(Ok(reply)) if reply.starts_with(b"+PONG") || reply.starts_with(b"-NOAUTH")
        )
    }
}

async fn log_in(socket: &mut BoxedSocket, token: &str) -> Result<(), Failure> {
    let parts = match token.split_once(':') {
        Some((user, password)) => vec!["AUTH", user, password],
        None => vec!["AUTH", token],
    };
    let mut frame = format!("*{}\r\n", parts.len());

    for part in parts {
        frame.push_str(&format!("${}\r\n{part}\r\n", part.len()));
    }
    let reply = exchange(socket, frame.as_bytes())
        .await
        .map_err(Failure::Unreachable)?;

    match json::error_of(&reply) {
        None => Ok(()),
        // Not about the credential: the server is starting, or full.
        Some(error) if error.starts_with("LOADING") || error.contains("max number of clients") => {
            Err(Failure::Unreachable(io::Error::other(error.to_owned())))
        }
        Some(error) => Err(Failure::Denied(error.to_owned())),
    }
}

/// One small request and its one reply, before the connection is shared.
async fn exchange(socket: &mut BoxedSocket, frame: &[u8]) -> io::Result<Vec<u8>> {
    socket.write_all(frame).await?;
    socket.flush().await?;
    let mut reply = Vec::new();

    loop {
        if socket.read_buf(&mut reply).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        match json::FrameScanner::default().scan(&reply) {
            Ok(Some(_)) => return Ok(reply),
            Ok(None) if reply.len() < 4096 => {}
            Ok(None) => return Err(io::Error::other("unexpected login reply")),
            Err(message) => return Err(io::Error::other(message)),
        }
    }
}

fn start(socket: BoxedSocket) -> Connection {
    let (reader, writer) = tokio::io::split(socket);
    let (jobs, queue) = mpsc::unbounded_channel();
    let waiting = Arc::new(Mutex::new(VecDeque::new()));
    let abort = Arc::new(Notify::new());
    let retired = Arc::new(Notify::new());
    let writing = tokio::spawn(write_jobs(
        writer,
        queue,
        Arc::clone(&waiting),
        Arc::clone(&retired),
    ));

    tokio::spawn(read_replies(
        reader,
        writing,
        waiting,
        retired,
        Arc::clone(&abort),
    ));

    Connection {
        jobs,
        opened: Instant::now(),
        abort,
    }
}

/// Writes queued jobs, several in one write when they pile up. Ends when nobody holds the
/// connection any more, or on a write error.
async fn write_jobs(
    mut writer: WriteHalf<BoxedSocket>,
    mut queue: mpsc::UnboundedReceiver<Job>,
    waiting: Arc<Mutex<VecDeque<Waiting>>>,
    retired: Arc<Notify>,
) {
    while let Some(job) = queue.recv().await {
        let mut frames = job.frames;
        let mut next = Some((job.replies, job.done));

        // In the waiting list before the bytes leave, and in the same order.
        while let Some((replies, done)) = next.take() {
            waiting
                .lock()
                .expect("waiting")
                .push_back(Waiting { replies, done });
            if frames.len() < WRITE_BATCH_BYTES
                && let Ok(job) = queue.try_recv()
            {
                frames.extend_from_slice(&job.frames);
                next = Some((job.replies, job.done));
            }
        }
        if writer.write_all(&frames).await.is_err() || writer.flush().await.is_err() {
            break;
        }
    }
    retired.notify_one();
}

async fn read_replies(
    mut reader: ReadHalf<BoxedSocket>,
    writing: JoinHandle<()>,
    waiting: Arc<Mutex<VecDeque<Waiting>>>,
    retired: Arc<Notify>,
    abort: Arc<Notify>,
) {
    let mut bytes: Vec<u8> = Vec::with_capacity(READ_BYTES);
    let mut scanner = json::FrameScanner::default();
    // Complete replies at the front of `bytes`, for the request that waits first.
    let (mut complete, mut replies) = (0, 0);
    let mut retiring = false;

    'open: loop {
        if retiring && waiting.lock().expect("waiting").is_empty() {
            break;
        }
        if bytes.capacity() - bytes.len() < READ_BYTES / 2 {
            bytes.reserve(READ_BYTES);
        }
        tokio::select! {
            read = reader.read_buf(&mut bytes) => match read {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            },
            () = retired.notified(), if !retiring => {
                retiring = true;
                continue;
            }
            () = abort.notified() => break,
        }

        let mut taken = 0;

        loop {
            match scanner.scan(&bytes[taken + complete..]) {
                Ok(Some(length)) => {
                    complete += length;
                    replies += 1;
                }
                Ok(None) => break,
                Err(message) => {
                    tracing::warn!(message, "closing a backend connection");
                    break 'open;
                }
            }
            let mut waiting = waiting.lock().expect("waiting");

            match waiting.front() {
                Some(first) if first.replies == replies => {
                    let first = waiting.pop_front().expect("front");

                    drop(waiting);
                    // The request may have given up; its replies are dropped then.
                    let _ = first.done.send(bytes[taken..taken + complete].to_vec());
                    taken += complete;
                    (complete, replies) = (0, 0);
                }
                Some(_) => {}
                // A reply nobody asked for: the two sides no longer agree.
                None => break 'open,
            }
        }
        bytes.drain(..taken);
        if bytes.is_empty() && bytes.capacity() > 4 * READ_BYTES {
            bytes = Vec::with_capacity(READ_BYTES);
        }
    }

    // First the writer, so nothing joins the waiting list after it is cleared. Dropping the
    // entries tells their requests that no reply will come.
    writing.abort();
    let _ = writing.await;
    waiting.lock().expect("waiting").clear();
}

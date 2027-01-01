//! Runs the gateway next to a server with `http_address`, as a child process.

use std::{
    io::{self, Read},
    process::{Child, Command, Stdio},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crate::{AppConfig, ShutdownToken};

const POLL: Duration = Duration::from_millis(50);
const FIRST_DELAY: Duration = Duration::from_millis(500);
const LAST_DELAY: Duration = Duration::from_secs(30);
/// A gateway that ran this long starts again without a growing delay.
const SETTLED: Duration = Duration::from_secs(60);
/// A little over what the gateway gives open requests.
const STOP_TIMEOUT: Duration = Duration::from_secs(7);

/// The gateway's process, kept running until the server stops.
pub struct Supervisor {
    stop: ShutdownToken,
    thread: Option<JoinHandle<()>>,
}

impl Supervisor {
    /// Starts the gateway when `http_address` is set.
    pub fn start(config: &AppConfig, shutdown: ShutdownToken) -> io::Result<Option<Self>> {
        let Some(address) = config.http_address.clone() else {
            return Ok(None);
        };
        let backend = local_backend(&config.address)?;
        let program = std::env::current_exe()?;
        let stop = ShutdownToken::default();
        let stopped = stop.clone();
        let thread = thread::Builder::new()
            .name("ruvio-http-watch".into())
            .spawn(move || {
                let launch = || {
                    let mut command = Command::new(&program);

                    // The server's own settings hold secrets the gateway has no use for.
                    for (name, _) in std::env::vars_os() {
                        let name = name.to_string_lossy();

                        if name.starts_with("RUVIO_") && !name.starts_with("RUVIO_GATEWAY_") {
                            command.env_remove(&*name);
                        }
                    }

                    command
                        .env_remove("RUVIO_GATEWAY_BACKEND_CA")
                        .args(["gateway", "--stop-with-stdin", "--address", &address])
                        .args(["--backend", &backend])
                        .stdin(Stdio::piped())
                        .spawn()
                };

                watch(launch, || stopped.is_requested() || shutdown.is_requested());
            })?;

        Ok(Some(Self {
            stop,
            thread: Some(thread),
        }))
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        self.stop.request();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Where this machine reaches a server that listens on `address`.
fn local_backend(address: &str) -> io::Result<String> {
    let mut address: std::net::SocketAddr = address
        .parse()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

    if address.ip().is_unspecified() {
        address.set_ip(if address.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }

    Ok(address.to_string())
}

fn watch(launch: impl Fn() -> io::Result<Child>, stopping: impl Fn() -> bool) {
    let mut delay = FIRST_DELAY;

    while !stopping() {
        let started = Instant::now();

        match launch() {
            Ok(mut child) => loop {
                if stopping() {
                    stop(&mut child);

                    return;
                }
                match child.try_wait() {
                    Ok(None) => thread::sleep(POLL),
                    Ok(Some(status)) => {
                        tracing::error!(%status, "the http gateway ended; starting it again");
                        break;
                    }
                    Err(error) => {
                        tracing::error!(%error, "cannot watch the http gateway");
                        stop(&mut child);
                        break;
                    }
                }
            },
            Err(error) => tracing::error!(%error, "cannot start the http gateway"),
        }

        if started.elapsed() > SETTLED {
            delay = FIRST_DELAY;
        }
        let until = Instant::now() + delay;

        while Instant::now() < until && !stopping() {
            thread::sleep(POLL);
        }
        delay = (delay * 2).min(LAST_DELAY);
    }
}

/// Closing its standard input asks the gateway to stop; one that does not is killed.
fn stop(child: &mut Child) {
    drop(child.stdin.take());
    let deadline = Instant::now() + STOP_TIMEOUT;

    while Instant::now() < deadline {
        if !matches!(child.try_wait(), Ok(None)) {
            return;
        }
        thread::sleep(POLL);
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// Requests `shutdown` when standard input ends, which it also does when the server that
/// started this process is killed.
pub fn stop_with_stdin(shutdown: ShutdownToken) -> io::Result<()> {
    thread::Builder::new()
        .name("ruvio-http-stdin".into())
        .spawn(move || {
            let mut buffer = [0; 64];

            while matches!(io::stdin().read(&mut buffer), Ok(read) if read > 0) {}
            shutdown.request();
        })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn a_gateway_that_ends_is_started_again() {
        let launches = Cell::new(0);

        watch(
            || {
                launches.set(launches.get() + 1);
                // Ends at once by itself: this test binary, asked for its test list.
                Command::new(std::env::current_exe()?)
                    .arg("--list")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .spawn()
            },
            || launches.get() == 2,
        );

        assert_eq!(launches.get(), 2);
    }

    #[test]
    fn the_gateway_dials_this_machine() {
        assert_eq!(local_backend("0.0.0.0:6379").unwrap(), "127.0.0.1:6379");
        assert_eq!(local_backend("[::]:6379").unwrap(), "[::1]:6379");
        assert_eq!(local_backend("10.0.0.5:7000").unwrap(), "10.0.0.5:7000");
        assert!(local_backend("localhost:6379").is_err());
    }
}

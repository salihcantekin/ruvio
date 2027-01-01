//! JSON commands to RESP frames, and RESP replies to JSON.

use std::borrow::Cow;

use base64::{Engine, prelude::BASE64_STANDARD};
use serde::{Deserialize, Deserializer, de};

use crate::protocol::{
    Command, ProtocolError, ProtocolLimits, command_may_block, parse_command_with_limits, table,
};

/// One command argument. Numbers and booleans are sent as their JSON text.
pub(super) struct Argument<'a>(Cow<'a, str>);

impl<'de: 'a, 'a> Deserialize<'de> for Argument<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl<'de> de::Visitor<'de> for Visitor {
            type Value = Argument<'de>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a string, number or boolean argument")
            }

            fn visit_borrowed_str<E>(self, text: &'de str) -> Result<Self::Value, E> {
                Ok(Argument(Cow::Borrowed(text)))
            }

            fn visit_str<E>(self, text: &str) -> Result<Self::Value, E> {
                Ok(Argument(Cow::Owned(text.to_owned())))
            }

            fn visit_u64<E>(self, number: u64) -> Result<Self::Value, E> {
                Ok(Argument(Cow::Owned(number.to_string())))
            }

            fn visit_i64<E>(self, number: i64) -> Result<Self::Value, E> {
                Ok(Argument(Cow::Owned(number.to_string())))
            }

            fn visit_f64<E>(self, number: f64) -> Result<Self::Value, E> {
                Ok(Argument(Cow::Owned(number.to_string())))
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(Argument(Cow::Borrowed(if value {
                    "true"
                } else {
                    "false"
                })))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

/// Appends the command as a RESP frame, or says why it cannot run over HTTP.
pub(super) fn encode(
    out: &mut Vec<u8>,
    arguments: &[Argument<'_>],
    limits: ProtocolLimits,
) -> Result<(), String> {
    let start = out.len();

    if arguments.is_empty() {
        return Err("ERR empty command".into());
    }
    out.extend_from_slice(format!("*{}\r\n", arguments.len()).as_bytes());
    for Argument(text) in arguments {
        out.extend_from_slice(format!("${}\r\n", text.len()).as_bytes());
        out.extend_from_slice(text.as_bytes());
        out.extend_from_slice(b"\r\n");
    }

    // The server's own parser decides what the command is, options included.
    match parse_command_with_limits(&out[start..], limits) {
        Ok(Some((command, _))) => {
            if allowed(&arguments[0].0, &command) {
                Ok(())
            } else {
                Err(format!(
                    "ERR {} is not available over HTTP",
                    arguments[0].0.to_ascii_uppercase()
                ))
            }
        }
        Ok(None) => Err("ERR incomplete command".into()),
        Err(
            ProtocolError::Invalid(message)
            | ProtocolError::LimitExceeded(message)
            | ProtocolError::Rejected { message, .. }
            | ProtocolError::Oversized { message, .. },
        ) => Err(format!("ERR {message}")),
        Err(ProtocolError::Io(error)) => Err(format!("ERR {error}")),
    }
}

/// Requests of one credential share connections. So nothing that waits, changes the
/// connection or answers later than in order; and nothing that operates the server.
fn allowed(name: &str, command: &Command<'_>) -> bool {
    if command_may_block(command) {
        return false;
    }
    let name = name.to_ascii_lowercase();

    if name == "ping" || name == "echo" {
        return true;
    }

    !name.ends_with("subscribe")
        && table::lookup(name.as_bytes()).is_some_and(|spec| {
            !spec
                .categories
                .iter()
                .any(|category| matches!(*category, "admin" | "connection" | "transaction"))
        })
}

/// Finds where a reply ends, without reading any byte twice when it arrives in pieces.
#[derive(Default)]
pub(super) struct FrameScanner {
    position: usize,
    /// Values still to come after the first, which is always expected.
    nested: u64,
}

impl FrameScanner {
    /// The length of the first reply in `bytes`, once it is complete. `bytes` must start with
    /// the bytes of the last call.
    pub(super) fn scan(&mut self, bytes: &[u8]) -> Result<Option<usize>, &'static str> {
        loop {
            let Some((line, next)) = line_at(bytes, self.position) else {
                return Ok(None);
            };
            let mut end = next;

            match line.first() {
                Some(b'+' | b'-' | b':') => {}
                Some(b'$') => {
                    if let Ok(length) = usize::try_from(length_of(line)?) {
                        end = next.checked_add(length + 2).ok_or("reply too long")?;
                        if bytes.len() < end {
                            return Ok(None);
                        }
                    }
                }
                Some(b'*') => {
                    let inner = u64::try_from(length_of(line)?).unwrap_or(0);

                    self.nested = self.nested.saturating_add(inner);
                }
                _ => return Err("the server sent something that is not RESP2"),
            }

            self.position = end;
            if self.nested == 0 {
                *self = Self::default();

                return Ok(Some(end));
            }
            self.nested -= 1;
        }
    }
}

fn line_at(bytes: &[u8], from: usize) -> Option<(&[u8], usize)> {
    let length = memchr::memchr(b'\n', bytes.get(from..)?)?;
    let line = &bytes[from..from + length];

    Some((line.strip_suffix(b"\r").unwrap_or(line), from + length + 1))
}

fn length_of(line: &[u8]) -> Result<i64, &'static str> {
    std::str::from_utf8(&line[1..])
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or("the server sent a bad length")
}

/// The next complete reply of `frames`, which holds only complete ones.
pub(super) fn take_frame<'a>(frames: &mut &'a [u8]) -> &'a [u8] {
    let length = FrameScanner::default()
        .scan(frames)
        .ok()
        .flatten()
        .unwrap_or(frames.len());
    let (frame, rest) = frames.split_at(length);

    *frames = rest;
    frame
}

/// Appends `{"result":...}`, or `{"error":"..."}` for an error reply.
pub(super) fn write_reply(out: &mut Vec<u8>, frame: &[u8], base64: bool) {
    if let Some(error) = error_of(frame) {
        write_error(out, error);

        return;
    }
    out.extend_from_slice(b"{\"result\":");
    write_value(out, frame, base64);
    out.push(b'}');
}

pub(super) fn write_error(out: &mut Vec<u8>, message: &str) {
    out.extend_from_slice(b"{\"error\":");
    write_string(out, message.as_bytes());
    out.push(b'}');
}

/// The text of an error reply.
pub(super) fn error_of(frame: &[u8]) -> Option<&str> {
    let (line, _) = line_at(frame, 0)?;

    line.strip_prefix(b"-")
        .map(|text| std::str::from_utf8(text).unwrap_or("ERR unreadable error"))
}

/// Writes the value of a complete reply. Arrays keep their own stack, so a deeply nested
/// reply of a script cannot exhaust the thread's.
fn write_value(out: &mut Vec<u8>, frame: &[u8], base64: bool) {
    let mut open: Vec<i64> = Vec::new();
    let mut position = 0;

    while let Some((line, next)) = line_at(frame, position) {
        position = next;
        let text = line.get(1..).unwrap_or_default();

        match line.first() {
            Some(b'*') => match length_of(line) {
                Ok(length) if length > 0 => {
                    out.push(b'[');
                    open.push(length);
                    continue;
                }
                Ok(0) => out.extend_from_slice(b"[]"),
                _ => out.extend_from_slice(b"null"),
            },
            Some(b'$') => match length_of(line).map(usize::try_from) {
                Ok(Ok(length)) => {
                    write_bytes(out, &frame[position..position + length], base64);
                    position += length + 2;
                }
                _ => out.extend_from_slice(b"null"),
            },
            Some(b':') => out.extend_from_slice(text),
            // "OK" stays readable in base64 mode: the Upstash SDK expects it so.
            Some(b'+') => write_bytes(out, text, base64 && text != b"OK"),
            _ => write_string(out, text),
        }

        while let Some(left) = open.last_mut() {
            *left -= 1;
            if *left > 0 {
                out.push(b',');
                break;
            }
            out.push(b']');
            open.pop();
        }
        if open.is_empty() {
            return;
        }
    }
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8], base64: bool) {
    if base64 {
        out.push(b'"');
        out.extend_from_slice(BASE64_STANDARD.encode(bytes).as_bytes());
        out.push(b'"');
    } else {
        write_string(out, bytes);
    }
}

/// Bytes that are not UTF-8 become U+FFFD; `Upstash-Encoding: base64` keeps them.
fn write_string(out: &mut Vec<u8>, bytes: &[u8]) {
    serde_json::to_writer(out, &*String::from_utf8_lossy(bytes)).expect("a string is JSON");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(json: &str) -> Result<String, String> {
        let arguments: Vec<Argument> = serde_json::from_str(json).map_err(|e| e.to_string())?;
        let mut out = Vec::new();

        encode(&mut out, &arguments, ProtocolLimits::default())?;
        Ok(String::from_utf8(out).unwrap())
    }

    fn reply(frame: &[u8], base64: bool) -> String {
        let mut out = Vec::new();

        write_reply(&mut out, frame, base64);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn commands_become_frames() {
        assert_eq!(
            encoded(r#"["SET","k","a\nb"]"#).unwrap(),
            "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\na\nb\r\n"
        );
        assert_eq!(
            encoded(r#"["zadd","z",1.5,"m"]"#).unwrap(),
            "*4\r\n$4\r\nzadd\r\n$1\r\nz\r\n$3\r\n1.5\r\n$1\r\nm\r\n"
        );
        assert!(encoded(r#"["SET","k",null]"#).is_err());
        assert!(encoded(r#"["SET","k",{"a":1}]"#).is_err());
        assert!(encoded("[]").is_err());
        assert!(encoded(r#"["NOPE"]"#).unwrap_err().starts_with("ERR "));
        assert!(encoded(r#"["GET"]"#).unwrap_err().starts_with("ERR "));
    }

    #[test]
    fn commands_that_need_their_own_connection_are_refused() {
        for json in [
            r#"["BLPOP","l","1"]"#,
            r#"["XREAD","BLOCK","0","STREAMS","s","$"]"#,
            r#"["WAIT","1","0"]"#,
            r#"["select","1"]"#,
            r#"["AUTH","p"]"#,
            r#"["HELLO","3"]"#,
            r#"["CLIENT","TRACKING","ON"]"#,
            r#"["MULTI"]"#,
            r#"["EXEC"]"#,
            r#"["WATCH","k"]"#,
            r#"["SUBSCRIBE","c"]"#,
            r#"["PSUBSCRIBE","c*"]"#,
            r#"["SSUBSCRIBE","c"]"#,
            r#"["UNSUBSCRIBE"]"#,
            r#"["SHUTDOWN"]"#,
            r#"["CONFIG","GET","*"]"#,
            r#"["ACL","WHOAMI"]"#,
        ] {
            assert!(
                encoded(json)
                    .unwrap_err()
                    .ends_with("is not available over HTTP"),
                "{json}"
            );
        }
        for json in [
            r#"["PING"]"#,
            r#"["PUBLISH","c","m"]"#,
            r#"["XREAD","STREAMS","s","0"]"#,
            r#"["EVAL","return 1","0"]"#,
        ] {
            assert!(encoded(json).is_ok(), "{json}");
        }
    }

    #[test]
    fn replies_become_json() {
        assert_eq!(reply(b"+OK\r\n", true), r#"{"result":"OK"}"#);
        assert_eq!(reply(b"$-1\r\n", false), r#"{"result":null}"#);
        assert_eq!(reply(b"*-1\r\n", false), r#"{"result":null}"#);
        assert_eq!(reply(b"*0\r\n", false), r#"{"result":[]}"#);
        assert_eq!(reply(b":-7\r\n", false), r#"{"result":-7}"#);
        assert_eq!(reply(b"$3\r\na\"\n\r\n", false), r#"{"result":"a\"\n"}"#);
        assert_eq!(reply(b"$2\r\n\xff\x00\r\n", true), r#"{"result":"/wA="}"#);
        assert_eq!(reply(b"-ERR no\r\n", false), r#"{"error":"ERR no"}"#);
        assert_eq!(
            reply(b"*3\r\n*2\r\n:1\r\n*0\r\n$1\r\na\r\n$-1\r\n", false),
            r#"{"result":[[1,[]],"a",null]}"#
        );
    }

    #[test]
    fn a_reply_is_found_at_every_split() {
        let first = b"*3\r\n$4\r\n\r\n*9\r\n*2\r\n:1\r\n+a\r\n*-1\r\n";
        let bytes = [&first[..], b":5\r\n"].concat();

        for split in 0..first.len() {
            let mut scanner = FrameScanner::default();

            assert_eq!(scanner.scan(&bytes[..split]).unwrap(), None, "{split}");
            assert_eq!(scanner.scan(&bytes).unwrap(), Some(first.len()), "{split}");
        }
        assert!(FrameScanner::default().scan(b"%1\r\n").is_err());
    }
}

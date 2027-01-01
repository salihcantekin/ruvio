// SPDX-License-Identifier: MIT
// RESP over a WebSocket (the HTTP gateway's `/ws`). The payload of binary frames is the byte stream
// of a TCP connection, so message boundaries mean nothing and replies go to the parser as they arrive.

import * as net from 'node:net';
import * as tls from 'node:tls';
import { createHash, randomBytes, randomFillSync } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { RuvioError, ConnectionError } from './errors.js';
import type { ConnectionOptions } from './connection.js';

/** @internal A checked `ws://` / `wss://` address with its credential. */
export interface WebSocketTarget {
  readonly secure: boolean;
  readonly host: string;
  readonly port: number;
  /** Value of the `Host` header. */
  readonly authority: string;
  readonly path: string;
  readonly token: string;
}

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_HEADER_BYTES = 16 * 1024;
const MAX_ERROR_BYTES = 8 * 1024;

const CONTINUATION = 0;
const BINARY = 2;
const CLOSE = 8;
const PING = 9;
const PONG = 10;

const NORMAL = 1000;
const PROTOCOL_ERROR = 1002;

const decode = (text: string): string => {
  try {
    return decodeURIComponent(text);
  } catch {
    throw new TypeError('ruvio: the WebSocket URL has a malformed percent escape in its credentials');
  }
};

/**
 * @internal Checks `webSocketUrl` and the options next to it; throws `TypeError`.
 * No message repeats the URL: it may carry the password.
 */
export function webSocketTarget(o: ConnectionOptions): WebSocketTarget {
  const bad = (why: string): never => {
    throw new TypeError('ruvio: ' + why);
  };
  let u: URL;
  try {
    u = new URL(o.webSocketUrl!);
  } catch {
    return bad('webSocketUrl is not a valid URL');
  }
  if (u.protocol !== 'ws:' && u.protocol !== 'wss:') bad('webSocketUrl must start with ws:// or wss://');
  if (u.href.includes('#')) bad('webSocketUrl must not have a fragment');
  if (o.path !== undefined) bad('webSocketUrl cannot be combined with path');
  if (o.seeds !== undefined && o.seeds.length > 0) bad('webSocketUrl names one server and cannot be combined with seeds');
  if (o.sentinelMaster !== undefined) bad('webSocketUrl names one server and cannot be combined with sentinelMaster');
  if (o.followPrimary === true) bad('webSocketUrl names one server and cannot be combined with followPrimary');
  const secure = u.protocol === 'wss:';
  if (!secure && o.tls) bad('tls needs a wss:// webSocketUrl');

  const username = o.username ?? (u.username ? decode(u.username) : undefined);
  const password = o.password ?? (u.password ? decode(u.password) : undefined);
  if (password === undefined || password === '') bad('a WebSocket connection needs a password');
  const token = username ? username + ':' + password : password!.includes(':') ? 'default:' + password : password!;
  if (!/^[\x21-\x7e]+$/.test(token)) bad('a WebSocket connection takes only visible ASCII (no spaces) in the username and password');

  return {
    secure,
    host: u.hostname.startsWith('[') ? u.hostname.slice(1, -1) : u.hostname,
    port: u.port ? Number(u.port) : secure ? 443 : 80,
    authority: u.host,
    path: (u.pathname === '' || u.pathname === '/' ? '/ws' : u.pathname) + u.search,
    token,
  };
}

const pool = Buffer.allocUnsafeSlow(4096);
let used = pool.length;
const mask = new Uint8Array(4);
const maskWord = new Uint32Array(mask.buffer);

/** One final frame, masked with a fresh key; `payload` is not changed. */
function frame(opcode: number, payload: Uint8Array): Buffer {
  const n = payload.length;
  const head = n < 126 ? 6 : n < 65536 ? 8 : 14;
  const room = Buffer.allocUnsafe(head + n + 3);
  // Starts where the payload lands on a 4 byte boundary, so it can be masked a word at a time.
  const start = -(room.byteOffset + head) & 3;
  const out = room.subarray(start, start + head + n);
  out[0] = 0x80 | opcode;
  if (n < 126) out[1] = 0x80 | n;
  else if (n < 65536) {
    out[1] = 0x80 | 126;
    out.writeUInt16BE(n, 2);
  } else {
    out[1] = 0x80 | 127;
    out.writeUInt32BE(Math.floor(n / 0x100000000), 2);
    out.writeUInt32BE(n >>> 0, 6);
  }
  if (used === pool.length) {
    randomFillSync(pool);
    used = 0;
  }
  for (let i = 0; i < 4; i++) out[head - 4 + i] = mask[i] = pool[used++]!;
  out.set(payload, head);
  let i = 0;
  if (n >= 64) {
    const words = new Uint32Array(out.buffer, out.byteOffset + head, n >>> 2);
    const key = maskWord[0]!;
    for (let w = 0; w < words.length; w++) words[w]! ^= key;
    i = words.length * 4;
  }
  for (; i < n; i++) out[head + i]! ^= mask[i & 3]!;
  return out;
}

/**
 * @internal The part of a `net.Socket` a connection uses. `connect` is emitted once the upgrade is
 * accepted; bytes written before that are held. Payload bytes go to `sink` as they are read.
 */
export class WebSocketStream extends EventEmitter {
  private readonly socket: net.Socket;
  private open = false;
  private dead = false;
  private held: Buffer[] = [];
  // Upgrade response: bytes so far and, for a refusal, its status, reason and where the body starts.
  private response: Buffer = Buffer.alloc(0);
  private refusal: { status: number; reason: string; body: number; length: number } | null = null;
  private readonly accept: string;
  // Frame decoder: header bytes so far, then the payload bytes of the current frame still to come.
  private readonly header = Buffer.alloc(10);
  private headerLength = 0;
  private remaining = 0;
  private opcode = 0;
  private fragmented = false;
  private readonly control = Buffer.alloc(125);
  private controlLength = 0;

  constructor(
    target: WebSocketTarget,
    options: ConnectionOptions,
    private readonly sink: (chunk: Buffer, length: number) => void,
  ) {
    super();
    const { host, port } = target;
    if (target.secure) {
      const topts: tls.ConnectionOptions = options.tls === true || !options.tls ? {} : options.tls;
      this.socket = tls.connect({
        host,
        port,
        ...(net.isIP(host) === 0 ? { servername: host } : {}),
        ...topts,
        ALPNProtocols: ['http/1.1'],
      });
    } else {
      this.socket = net.connect({ host, port });
    }
    const socket = this.socket;
    socket.setNoDelay(options.noDelay ?? true);
    if (options.keepAlive ?? true) socket.setKeepAlive(true, 30000);

    const key = randomBytes(16).toString('base64');
    this.accept = createHash('sha1').update(key + GUID).digest('base64');
    socket.once(target.secure ? 'secureConnect' : 'connect', () => {
      socket.write(
        `GET ${target.path} HTTP/1.1\r\nHost: ${target.authority}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n` +
          `Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ${key}\r\nAuthorization: Bearer ${target.token}\r\n\r\n`,
      );
    });
    socket.on('data', (d: Buffer) => {
      if (this.dead) return;
      if (this.open) this.read(d);
      else this.upgrade(d);
    });
    socket.on('end', () => {
      if (this.refusal !== null && !this.dead) this.refuse();
    });
    socket.on('error', (err) => this.emit('error', err));
    socket.on('close', () => {
      this.dead = true;
      this.emit('close');
    });
  }

  write(chunk: Uint8Array): void {
    if (this.dead) return;
    if (this.open) this.socket.write(frame(BINARY, chunk));
    else this.held.push(frame(BINARY, chunk));
  }

  /** Sends a close frame when it can go out at once, and closes the socket without waiting for an answer. */
  destroy(err?: Error): void {
    if (!this.dead && this.open) this.sendClose(err === undefined ? NORMAL : PROTOCOL_ERROR);
    this.dead = true;
    this.held = [];
    this.socket.destroy(err);
  }

  private sendClose(code: number): void {
    this.open = false;
    this.socket.write(frame(CLOSE, Uint8Array.of(code >> 8, code & 255)));
  }

  private fail(why: string): void {
    this.destroy(new ConnectionError('ruvio: ' + why));
  }

  private upgrade(d: Buffer): void {
    this.response = this.response.length === 0 ? d : Buffer.concat([this.response, d]);
    if (this.refusal !== null) return this.checkRefusal();
    const end = this.response.indexOf('\r\n\r\n');
    if (end < 0 ? this.response.length >= MAX_HEADER_BYTES : end + 4 > MAX_HEADER_BYTES) {
      return this.fail('the WebSocket upgrade response header is too large');
    }
    if (end < 0) return;
    const lines = this.response.toString('latin1', 0, end).split('\r\n');
    const first = /^HTTP\/1\.[01] (\d{3}) ?(.*)$/.exec(lines[0]!);
    if (first === null) return this.fail('the WebSocket upgrade was not answered with HTTP');
    const headers = new Map<string, string>();
    for (let i = 1; i < lines.length; i++) {
      const colon = lines[i]!.indexOf(':');
      if (colon < 0) continue;
      const name = lines[i]!.slice(0, colon).toLowerCase();
      const value = lines[i]!.slice(colon + 1).trim();
      const before = headers.get(name);
      headers.set(name, before === undefined ? value : before + ', ' + value);
    }
    const status = Number(first[1]);
    if (status !== 101) {
      const length = headers.get('content-length');
      this.refusal = { status, reason: first[2]!, body: end + 4, length: length === undefined ? Infinity : Number(length) };
      return this.checkRefusal();
    }
    const has = (name: string, token: string) => (headers.get(name) ?? '').toLowerCase().split(',').some((p) => p.trim() === token);
    if (!has('upgrade', 'websocket') || !has('connection', 'upgrade') || headers.get('sec-websocket-accept') !== this.accept) {
      return this.fail('the WebSocket upgrade response is not valid');
    }
    const rest = this.response.subarray(end + 4);
    this.response = Buffer.alloc(0);
    this.open = true;
    for (const f of this.held) this.socket.write(f);
    this.held = [];
    this.emit('connect');
    if (rest.length > 0 && !this.dead) this.read(rest);
  }

  private refusalText(): string | undefined {
    const r = this.refusal!;
    try {
      const error = JSON.parse(this.response.toString('utf8', r.body, r.body + MAX_ERROR_BYTES))?.error;
      return typeof error === 'string' ? error : undefined;
    } catch {
      return undefined;
    }
  }

  private checkRefusal(): void {
    const r = this.refusal!;
    if (this.response.length - r.body >= Math.min(r.length, MAX_ERROR_BYTES) || this.refusalText() !== undefined) this.refuse();
  }

  private refuse(): void {
    const { status, reason } = this.refusal!;
    const text = this.refusalText() ?? reason;
    // A 401 is a refused AUTH, so it carries the server's error like one.
    this.destroy(
      status === 401
        ? new RuvioError(text)
        : new ConnectionError(`ruvio: the WebSocket upgrade was refused with status ${status}: ${text}`),
    );
  }

  private read(chunk: Buffer): void {
    const end = chunk.length;
    let p = 0;
    // `dead` is checked each round: the sink may close this connection.
    while (p < end && !this.dead) {
      if (this.remaining === 0) {
        p = this.readHeader(chunk, p);
        continue;
      }
      const n = Math.min(this.remaining, end - p);
      this.remaining -= n;
      if (this.opcode >= CLOSE) {
        chunk.copy(this.control, this.controlLength, p, p + n);
        this.controlLength += n;
        if (this.remaining === 0) this.onControl();
      } else {
        this.sink(n === end ? chunk : chunk.subarray(p, p + n), n);
      }
      p += n;
    }
  }

  private readHeader(chunk: Buffer, p: number): number {
    const h = this.header;
    while (p < chunk.length) {
      h[this.headerLength++] = chunk[p++]!;
      const have = this.headerLength;
      if (have < 2) continue;
      const short = h[1]! & 0x7f;
      if (have === 2) {
        const why = this.check(h[0]!, h[1]!);
        if (why !== null) {
          this.fail('WebSocket protocol error: ' + why);
          return chunk.length;
        }
      }
      if (have < (short < 126 ? 2 : short === 126 ? 4 : 10)) continue;
      const length = short < 126 ? short : short === 126 ? h.readUInt16BE(2) : h.readUInt32BE(2) * 0x100000000 + h.readUInt32BE(6);
      if (!Number.isSafeInteger(length)) {
        this.fail('WebSocket protocol error: frame too long');
        return chunk.length;
      }
      this.headerLength = 0;
      this.remaining = length;
      this.opcode = h[0]! & 0x0f;
      if (this.opcode < CLOSE) this.fragmented = (h[0]! & 0x80) === 0;
      else if (length === 0) this.onControl();
      break;
    }
    return p;
  }

  private check(first: number, second: number): string | null {
    if ((first & 0x70) !== 0) return 'reserved bit set';
    if ((second & 0x80) !== 0) return 'masked frame';
    const opcode = first & 0x0f;
    if (opcode === BINARY) return this.fragmented ? 'message inside a message' : null;
    if (opcode === CONTINUATION) return this.fragmented ? null : 'continuation of nothing';
    if (opcode !== CLOSE && opcode !== PING && opcode !== PONG) return opcode === 1 ? 'text frame' : 'unknown opcode';
    if ((first & 0x80) === 0) return 'fragmented control frame';
    return (second & 0x7f) > 125 ? 'control frame too long' : null;
  }

  private onControl(): void {
    const payload = this.control.subarray(0, this.controlLength);
    this.controlLength = 0;
    // Every frame goes out in one write, so a pong cannot land inside a data frame.
    if (this.opcode === PING) {
      if (this.open) this.socket.write(frame(PONG, payload));
    } else if (this.opcode === CLOSE) this.destroy();
    this.opcode = CONTINUATION;
  }
}

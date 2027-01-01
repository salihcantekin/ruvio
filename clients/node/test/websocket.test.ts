// SPDX-License-Identifier: MIT
// The WebSocket framing and upgrade against a scripted endpoint.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createClient, createClusterClient, RuvioClient, RuvioError, ConnectionError, type ClientOptions } from '../src/index.js';
import { WebSocketStream, webSocketTarget } from '../src/websocket.js';
import { fakeWs, serverFrame, switching, type Peer } from './fake-ws-server.js';
import { rejects, until, within } from './helpers.js';

const FIN = 0x80;
const CONT = 0;
const TEXT = 1;
const BINARY = 2;
const CLOSE = 8;
const PING = 9;
const PONG = 10;

const client = (url: string, extra: ClientOptions = {}) =>
  new RuvioClient({ webSocketUrl: url, password: 'pw', reconnect: false, ...extra });

const reply = (p: Peer, text: string | Buffer) => p.socket.write(serverFrame(FIN | BINARY, text));

test('the upgrade request carries the host, a random key and the token, and no AUTH follows', async () => {
  const server = await fakeWs(undefined, (p) => reply(p, '$1\r\nv\r\n'));
  try {
    const keys = new Set<string>();
    const cases: [string, ClientOptions, string, string][] = [
      ['', { password: 'pw' }, '/ws', 'pw'],
      ['/', { password: 'a:b' }, '/ws', 'default:a:b'],
      ['/other/path?x=1', { username: 'app', password: 'a:b' }, '/other/path?x=1', 'app:a:b'],
    ];
    for (const [path, options, wanted, token] of cases) {
      const c = client(server.url + path, options);
      assert.equal(await within(c.get('k'), 'the reply'), 'v');
      c.disconnect();
      const peer = server.peers.at(-1)!;
      assert.ok(peer.request.startsWith(`GET ${wanted} HTTP/1.1\r\n`), peer.request);
      assert.ok(peer.request.includes(`\r\nHost: ${server.url.slice(5)}\r\n`), peer.request);
      assert.ok(peer.request.includes('\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n'), peer.request);
      assert.ok(peer.request.includes(`\r\nAuthorization: Bearer ${token}\r\n`), peer.request);
      const key = /Sec-WebSocket-Key: (\S+)/.exec(peer.request)![1]!;
      assert.equal(Buffer.from(key, 'base64').length, 16);
      keys.add(key);
      assert.equal(peer.frames[0]!.payload.toString(), '*2\r\n$3\r\nGET\r\n$1\r\nk\r\n');
    }
    assert.equal(keys.size, cases.length);
  } finally {
    await server.close();
  }
});

test('credentials in the address are percent decoded and explicit options win', () => {
  const url = 'wss://u%40x:p%3Aw@[::1]:444';
  assert.deepEqual(webSocketTarget({ webSocketUrl: url }), {
    secure: true,
    host: '::1',
    port: 444,
    authority: '[::1]:444',
    path: '/ws',
    token: 'u@x:p:w',
  });
  assert.equal(webSocketTarget({ webSocketUrl: url, username: 'me', password: 'other' }).token, 'me:other');
  assert.equal(webSocketTarget({ webSocketUrl: 'ws://h:80', password: 'p' }).authority, 'h');
  assert.equal(webSocketTarget({ webSocketUrl: 'wss://h', password: 'p' }).port, 443);
});

test('a bad address or a conflicting option throws a TypeError that does not show the password', () => {
  const url = 'ws://u:hunter2@h';
  const bad: ClientOptions[] = [
    { webSocketUrl: 'ws://h' },
    { webSocketUrl: 'ws://u@h' },
    { webSocketUrl: 'http://u:hunter2@h' },
    { webSocketUrl: url + '/#' },
    { webSocketUrl: url + '/ws#part' },
    { webSocketUrl: 'ws://u:hunter2@[' },
    { webSocketUrl: 'ws://u:hunter2%zz@h' },
    { webSocketUrl: 'ws://h', password: 'hunter2 two' },
    { webSocketUrl: 'ws://h', password: 'hunter2\r\nX: y' },
    { webSocketUrl: 'ws://h', password: 'hunter2é' },
    { webSocketUrl: url, seeds: ['h:1'] },
    { webSocketUrl: url, sentinelMaster: 'main' },
    { webSocketUrl: url, followPrimary: true },
    { webSocketUrl: url, path: '/tmp/s' },
    { webSocketUrl: url, tls: true },
  ];
  for (const options of bad) {
    for (const make of [createClient, createClusterClient]) {
      assert.throws(
        () => make(options),
        (e: Error) => e instanceof TypeError && !e.message.includes('hunter2') && e.message.startsWith('ruvio: '),
        JSON.stringify(options),
      );
    }
  }
  for (const text of ['ws://h', url + '/#f']) {
    assert.throws(() => createClient(text), TypeError);
    assert.throws(() => createClusterClient(text), TypeError);
  }
  assert.throws(() => createClusterClient({ webSocketUrl: url, cluster: true }), TypeError);
  assert.throws(() => createClusterClient({ webSocketUrl: url, readPolicy: 'prefer-replica' }), TypeError);
  assert.throws(() => createClusterClient({ webSocketUrl: url, seeds: ['h:1'] }), TypeError);
});

test('payload bytes come out the same wherever the frames are split', async () => {
  const server = await fakeWs();
  const got: Buffer[] = [];
  const target = webSocketTarget({ webSocketUrl: server.url, password: 'pw' });
  const stream = new WebSocketStream(target, {}, (d, n) => got.push(Buffer.from(d.subarray(0, n))));
  try {
    await within(new Promise((r) => stream.once('connect', r)), 'the upgrade');
    const raw = (stream as unknown as { socket: { emit(name: 'data', d: Buffer): void } }).socket;
    const long = Buffer.alloc(300, 'x');
    const bytes = Buffer.concat([
      serverFrame(BINARY, 'first '),
      serverFrame(FIN | PING, 'hi'),
      serverFrame(CONT, 'second '),
      serverFrame(FIN | PONG),
      serverFrame(FIN | CONT, ''),
      serverFrame(FIN | BINARY, ''),
      serverFrame(FIN | BINARY, long),
    ]);
    const expected = Buffer.concat([Buffer.from('first second '), long]);
    for (let split = 1; split < bytes.length; split++) {
      got.length = 0;
      raw.emit('data', bytes.subarray(0, split));
      raw.emit('data', bytes.subarray(split));
      assert.deepEqual(Buffer.concat(got), expected, `split at ${split}`);
    }
    got.length = 0;
    for (let i = 0; i < bytes.length; i++) raw.emit('data', bytes.subarray(i, i + 1));
    assert.deepEqual(Buffer.concat(got), expected);

    // A frame with an 8 byte length is passed on before it ends.
    const huge = Buffer.alloc(70_000, 'y');
    const big = serverFrame(FIN | BINARY, huge);
    got.length = 0;
    raw.emit('data', big.subarray(0, 1010));
    assert.equal(Buffer.concat(got).length, 1000);
    raw.emit('data', big.subarray(1010));
    assert.deepEqual(Buffer.concat(got), huge);
  } finally {
    stream.destroy();
    await server.close();
  }
});

test('bytes sent with the upgrade response are not lost', async () => {
  const server = await fakeWs((p) => {
    p.socket.write(Buffer.concat([Buffer.from(switching(p.request)), serverFrame(FIN | BINARY, '$5\r\nearly\r\n')]));
  });
  const c = client(server.url);
  try {
    assert.equal(await within(c.get('k'), 'the reply'), 'early');
  } finally {
    c.disconnect();
    await server.close();
  }
});

test('every frame is binary, final and masked with its own key at each length form', async () => {
  let data = Buffer.alloc(0);
  let size = 0;
  const server = await fakeWs(undefined, (p, f) => {
    if (f.opcode !== BINARY) return;
    data = Buffer.concat([data, f.payload]);
    if (data.length === size) reply(p, '+OK\r\n');
  });
  const c = client(server.url);
  try {
    for (const n of [0, 1, 100, 126, 127, 65_535, 65_536, 200_003]) {
      const value = Buffer.alloc(n);
      for (let i = 0; i < n; i++) value[i] = i % 251;
      const copy = Buffer.from(value);
      const wanted = Buffer.concat([Buffer.from(`*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$${n}\r\n`), value, Buffer.from('\r\n')]);
      data = Buffer.alloc(0);
      size = wanted.length;
      assert.equal(await within(c.set('k', value), `SET of ${n} bytes`), 'OK');
      assert.deepEqual(data, wanted);
      assert.deepEqual(value, copy, 'the caller buffer is not masked in place');
    }
    const frames = server.peers[0]!.frames;
    assert.ok(frames.every((f) => f.fin && f.opcode === BINARY));
    assert.equal(new Set(frames.map((f) => f.mask)).size, frames.length);
  } finally {
    c.disconnect();
    await server.close();
  }
});

test('a ping is answered with its payload and closing sends a close frame', async () => {
  const server = await fakeWs(undefined, (p, f) => {
    if (f.opcode === BINARY) p.socket.write(Buffer.concat([serverFrame(FIN | PING, 'are you there'), serverFrame(FIN | PING), serverFrame(FIN | BINARY, '+PONG\r\n')]));
  });
  const c = client(server.url);
  try {
    assert.equal(await within(c.ping(), 'the reply'), 'PONG');
    const frames = server.peers[0]!.frames;
    await until(() => frames.length === 3, 'two pongs');
    assert.deepEqual(frames.slice(1).map((f) => [f.opcode, f.payload.toString()]), [[PONG, 'are you there'], [PONG, '']]);
    c.disconnect();
    await until(() => frames.length === 4, 'the close frame');
    assert.deepEqual([frames[3]!.opcode, frames[3]!.payload.readUInt16BE(0)], [CLOSE, 1000]);
  } finally {
    c.disconnect();
    await server.close();
  }
});

test('a close frame or a dropped socket fails pending commands with a ConnectionError and the next one reconnects', async () => {
  let turn = 0;
  const server = await fakeWs(undefined, (p, f) => {
    if (f.opcode !== BINARY) return;
    turn++;
    if (turn === 1) p.socket.write(serverFrame(FIN | CLOSE, Buffer.from([3, 233])));
    else if (turn === 2) p.socket.destroy();
    else reply(p, '+PONG\r\n');
  });
  const c = client(server.url, { reconnect: true });
  try {
    for (const what of ['close frame', 'dropped socket']) {
      const e = await within(rejects(c.ping()), what);
      assert.ok(e instanceof ConnectionError, `${what}: ${e}`);
    }
    assert.equal(await within(c.ping(), 'the reply after reconnecting'), 'PONG');
    await until(() => server.peers[0]!.frames.some((f) => f.opcode === CLOSE), 'the echoed close frame');
  } finally {
    c.disconnect();
    await server.close();
  }
});

test('a frame that breaks the protocol ends the connection', async () => {
  const bad: [Buffer, string][] = [
    [Buffer.from([FIN | BINARY, 0x81, 0, 0, 0, 0, 1]), 'masked frame'],
    [serverFrame(FIN | TEXT, 'x'), 'text frame'],
    [serverFrame(FIN | 0x40 | BINARY, 'x'), 'reserved bit set'],
    [serverFrame(FIN | 3, 'x'), 'unknown opcode'],
    [serverFrame(FIN | CONT, 'x'), 'continuation of nothing'],
    [Buffer.concat([serverFrame(BINARY, '+'), serverFrame(FIN | BINARY, 'x')]), 'message inside a message'],
    [serverFrame(PING, 'x'), 'fragmented control frame'],
    [serverFrame(FIN | PING, Buffer.alloc(126)), 'control frame too long'],
    [Buffer.from([FIN | BINARY, 127, 0xff, 0, 0, 0, 0, 0, 0, 0]), 'frame too long'],
  ];
  for (const [bytes, why] of bad) {
    const server = await fakeWs(undefined, (p, f) => {
      if (f.opcode === BINARY) p.socket.write(bytes);
    });
    const c = client(server.url);
    try {
      const e = await within(rejects(c.ping()), why);
      assert.ok(e instanceof ConnectionError && e.message.includes('WebSocket protocol error: ' + why), `${why}: ${e.message}`);
    } finally {
      c.disconnect();
      await server.close();
    }
  }
});

test('a refused upgrade reports the status and the server text', async () => {
  const json = (status: string, body: string) => (p: Peer) => {
    p.socket.write(`HTTP/1.1 ${status}\r\ncontent-type: application/json\r\ncontent-length: ${Buffer.byteLength(body)}\r\n\r\n`);
    p.socket.write(body);
  };
  const failure = async (answer: (p: Peer) => void): Promise<ConnectionError> => {
    const server = await fakeWs(answer);
    const c = client(server.url);
    try {
      return (await within(rejects(c.ping()), 'the refusal')) as unknown as ConnectionError;
    } finally {
      c.disconnect();
      await server.close();
    }
  };

  const denied = await failure(json('401 Unauthorized', '{"error":"WRONGPASS no such pair"}'));
  assert.ok(denied instanceof ConnectionError);
  const cause = (denied as Error).cause as RuvioError;
  assert.ok(cause instanceof RuvioError);
  assert.deepEqual([cause.code, cause.message], ['WRONGPASS', 'WRONGPASS no such pair']);

  const busy = await failure(json('503 Service Unavailable', '{"error":"ERR too many WebSockets"}'));
  assert.ok(busy.message.includes('status 503: ERR too many WebSockets'), busy.message);

  const proxy = await failure((p) => p.socket.end('HTTP/1.1 502 Bad Gateway\r\n\r\n<html>oops</html>'));
  assert.ok(proxy.message.includes('status 502: Bad Gateway'), proxy.message);

  const endless = await failure((p) => p.socket.write('HTTP/1.1 500 Broken\r\n\r\n' + 'x'.repeat(9000)));
  assert.ok(endless.message.includes('status 500: Broken'), endless.message);

  const forged = await failure((p) => p.socket.write(switching(p.request).replace(/Accept: \S+/, 'Accept: bm9wZQ==')));
  assert.ok(forged.message.includes('upgrade response is not valid'), forged.message);

  const oversized = await failure((p) => p.socket.write('HTTP/1.1 101 Switching Protocols\r\nX: ' + 'x'.repeat(17_000)));
  assert.ok(oversized.message.includes('header is too large'), oversized.message);
});

test('the connect timeout covers an upgrade that is never answered', async () => {
  const server = await fakeWs(() => undefined);
  const c = client(server.url, { connectTimeoutMs: 200 });
  try {
    const e = await within(rejects(c.ping()), 'the connect timeout');
    assert.ok(e instanceof ConnectionError && e.message.includes('connect timeout'), e.message);
  } finally {
    c.disconnect();
    await server.close();
  }
});

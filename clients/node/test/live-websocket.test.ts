// SPDX-License-Identifier: MIT
// Live: the client over the HTTP gateway's WebSocket, plain and TLS.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createClient, createClusterClient, RuvioError, ConnectionError, type ClientOptions, type PubSubMessage } from '../src/index.js';
import { rejects, until, within } from './helpers.js';

const URL_ = process.env.RUVIO_WS_URL;
const SKIP = URL_ ? false : 'RUVIO_WS_URL not set';
const options = (extra: ClientOptions = {}): ClientOptions => ({ webSocketUrl: URL_!, password: process.env.RUVIO_WS_PASSWORD!, ...extra });

test('commands, a pipeline and a large value over a WebSocket', { skip: SKIP }, async () => {
  const c = createClient(options({ name: 'node-ws' }));
  try {
    assert.equal(await c.set('ws:k', 'v'), 'OK');
    assert.equal(await c.get('ws:k'), 'v');
    assert.equal(await c.clientGetname(), 'node-ws');
    assert.deepEqual(await c.pipeline().set('ws:p', '1').incr('ws:p').get('ws:p').exec(), ['OK', 2, '2']);
    const big = Buffer.alloc(300 * 1024);
    for (let i = 0; i < big.length; i++) big[i] = i % 253;
    await c.set('ws:big', big);
    assert.deepEqual(await c.binary.get('ws:big'), big);
    const many = await Promise.all(Array.from({ length: 2000 }, (_, i) => c.echo(String(i))));
    assert.deepEqual(many, Array.from({ length: 2000 }, (_, i) => String(i)));
  } finally {
    await c.quit();
  }
});

test('an address string with the password connects, also with RESP3', { skip: SKIP }, async () => {
  const url = URL_!.replace('ws://', `ws://:${encodeURIComponent(process.env.RUVIO_WS_PASSWORD!)}@`);
  const c = createClient(url);
  const three = createClient({ webSocketUrl: url, protocol: 3 });
  try {
    assert.equal(await c.ping(), 'PONG');
    assert.equal((await three.hello())['proto'], 3);
  } finally {
    await c.quit();
    await three.quit();
  }
});

test('a transaction and SELECT stay on the one connection', { skip: SKIP }, async () => {
  const c = createClient(options({ db: 3 }));
  const other = createClient(options());
  try {
    await c.del('ws:tx', 'ws:db');
    await other.del('ws:db');
    assert.deepEqual(await c.multi().incr('ws:tx').incr('ws:tx').exec(), [1, 2]);
    await c.set('ws:db', 'three');
    assert.equal(await other.get('ws:db'), null);
    await other.select(3);
    assert.equal(await other.get('ws:db'), 'three');
    await c.watch('ws:tx');
    await other.set('ws:tx', '10');
    assert.equal(await c.multi().incr('ws:tx').exec(), null);
  } finally {
    await c.quit();
    await other.quit();
  }
});

test('a blocking pop waits on its connection for a push from another', { skip: SKIP }, async () => {
  const c = createClient(options());
  const blocked = c.duplicate();
  try {
    await c.del('ws:queue', 'ws:ready');
    // Both go out in one write, so the server has the pop once the marker can be read.
    const marker = blocked.rpush('ws:ready', '1');
    const popped = blocked.blpop('ws:queue', 0);
    assert.deepEqual(await c.blpop('ws:ready', 10), ['ws:ready', '1']);
    await c.rpush('ws:queue', 'job');
    assert.deepEqual(await within(popped, 'the pushed item'), ['ws:queue', 'job']);
    assert.equal(await marker, 1);
  } finally {
    // Not `quit`: after a failure the pop may still be waiting, with nothing to end it.
    blocked.disconnect();
    await c.quit();
  }
});

test('published messages arrive at a subscriber', { skip: SKIP }, async () => {
  const c = createClient(options());
  const sub = c.subscriber();
  try {
    const got: PubSubMessage[] = [];
    sub.on('message', (m) => got.push(m));
    await within(sub.subscribe('ws:news'), 'the subscribe confirmation');
    await within(sub.psubscribe('ws:alert.*'), 'the pattern confirmation');
    await c.publish('ws:news', 'one');
    await c.publish('ws:alert.disk', 'two');
    await until(() => got.length === 2, 'both messages');
    assert.deepEqual(got.map((m) => [m.channel, m.message]), [['ws:news', 'one'], ['ws:alert.disk', 'two']]);
  } finally {
    sub.close();
    await c.quit();
  }
});

test('a wrong password is refused like a refused AUTH', { skip: SKIP }, async () => {
  const c = createClient(options({ password: 'not-the-password', reconnect: false }));
  try {
    const e = await within(rejects(c.ping()), 'the refusal');
    assert.ok(e instanceof ConnectionError, String(e));
    const cause = (e as Error).cause;
    assert.ok(cause instanceof RuvioError, String(cause));
    assert.match(cause.code, /^(WRONGPASS|ERR|NOAUTH)$/);
    assert.ok(!e.message.includes('not-the-password'), e.message);
  } finally {
    c.disconnect();
  }
});

test('a killed connection is opened again by the next command', { skip: SKIP }, async () => {
  const c = createClient(options({ db: 2 }));
  const victim = c.duplicate();
  try {
    await victim.set('ws:again', 'yes');
    const id = await victim.clientId();
    const dropped = new Promise((r) => victim.on('disconnect', r));
    assert.equal(await c.clientKill({ id, skipMe: true }), 1);
    await within(dropped, 'the killed connection to close');
    assert.equal(await victim.get('ws:again'), 'yes');
    assert.notEqual(await victim.clientId(), id);
  } finally {
    await victim.quit();
    await c.quit();
  }
});

test('a cluster client with its default discovery works as a single server', { skip: SKIP }, async () => {
  const c = createClusterClient(options());
  try {
    await c.connect();
    assert.equal(c.isCluster, false);
    await c.del('ws:c');
    assert.equal(await c.set('ws:c', '1'), 'OK');
    assert.deepEqual(await c.pipeline().incr('ws:c').get('ws:c').exec(), [2, '2']);
    assert.deepEqual(await c.multi().incr('ws:c').exec(), [3]);
  } finally {
    await c.quit();
  }
});

const WSS = process.env.RUVIO_WSS_URL;

test('wss trusts the given CA and refuses the certificate without it', { skip: WSS ? false : 'RUVIO_WSS_URL not set' }, async () => {
  const ca = readFileSync(process.env.RUVIO_TLS_CA!);
  const trusting = createClient(options({ webSocketUrl: WSS!, tls: { ca } }));
  const wary = createClient(options({ webSocketUrl: WSS!, reconnect: false }));
  try {
    const big = 'z'.repeat(300 * 1024);
    assert.equal(await trusting.set('ws:tls', big), 'OK');
    assert.equal(await trusting.get('ws:tls'), big);
    const e = await within(rejects(wary.ping()), 'the certificate refusal');
    assert.ok(e instanceof ConnectionError, String(e));
    assert.match((e as Error).message, /certificate/);
  } finally {
    await trusting.quit();
    wary.disconnect();
  }
});

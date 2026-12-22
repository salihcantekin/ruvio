// SPDX-License-Identifier: MIT
// `withFallback`: only an outage reaches the fallback.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer, type AddressInfo } from 'node:net';
import { ConnectionError, RuvioClient, RuvioError, isOutage, withFallback } from '../src/index.js';
import { SKIP, live, within } from './helpers.js';

const CASES: [Error, boolean][] = [
  [new RuvioError('LOADING dataset'), true],
  [new RuvioError('MASTERDOWN link'), true],
  [new RuvioError('CLUSTERDOWN down'), true],
  [new ConnectionError('ruvio: connection closed'), true],
  [new RuvioError('TRYAGAIN moving'), false],
  [new RuvioError('READONLY replica'), false],
  [new RuvioError('NOREPLICAS'), false],
  [new RuvioError('WRONGTYPE key'), false],
  [new DOMException('aborted', 'AbortError'), false],
];

test('only an outage reaches the fallback', async () => {
  for (const [error, outage] of CASES) {
    assert.equal(isOutage(error), outage, error.message);
    const run = withFallback(() => Promise.reject<string>(error), () => 'fallback');
    if (outage) assert.equal(await run, 'fallback');
    else await assert.rejects(run, (e) => e === error);
  }
  assert.equal(await withFallback(() => 1, () => assert.fail('fallback ran')), 1);
});

test('a server that drops the connection reaches the fallback', async () => {
  const server = createServer((socket) => socket.destroy());
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const client = new RuvioClient({ host: '127.0.0.1', port: (server.address() as AddressInfo).port });
  try {
    const value = await within(withFallback(() => client.get('key'), () => 'fallback'), 'the fallback');
    assert.equal(value, 'fallback');
  } finally {
    await client.quit();
    server.close();
  }
});

test('a WRONGTYPE reply reaches the caller', { skip: SKIP }, async () => {
  const client = await live(3);
  try {
    await client.rpush('fallback:list', 'a');
    await assert.rejects(
      withFallback(() => client.get('fallback:list'), () => assert.fail('fallback ran')),
      (e) => e instanceof RuvioError && e.code === 'WRONGTYPE',
    );
  } finally {
    await client.quit();
  }
});

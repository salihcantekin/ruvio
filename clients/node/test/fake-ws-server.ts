// SPDX-License-Identifier: MIT
// A scripted WebSocket endpoint on 127.0.0.1:0 for the framing tests.

import * as net from 'node:net';
import { createHash } from 'node:crypto';

export interface ClientFrame {
  fin: boolean;
  opcode: number;
  mask: string;
  payload: Buffer;
}

export interface Peer {
  socket: net.Socket;
  request: string;
  frames: ClientFrame[];
}

/** Bytes of one unmasked server frame; `first` is the FIN, reserved and opcode byte. */
export function serverFrame(first: number, payload: Buffer | string = ''): Buffer {
  const data = Buffer.from(payload);
  const n = data.length;
  let head: Buffer;
  if (n < 126) head = Buffer.from([first, n]);
  else if (n < 65536) {
    head = Buffer.from([first, 126, 0, 0]);
    head.writeUInt16BE(n, 2);
  } else {
    head = Buffer.from([first, 127, 0, 0, 0, 0, 0, 0, 0, 0]);
    head.writeBigUInt64BE(BigInt(n), 2);
  }
  return Buffer.concat([head, data]);
}

export function switching(request: string): string {
  const key = /^Sec-WebSocket-Key: (.*)$/im.exec(request)![1]!.trim();
  const accept = createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  return `HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`;
}

function takeFrame(b: Buffer): { frame: ClientFrame; size: number } | null {
  if (b.length < 2) return null;
  const short = b[1]! & 0x7f;
  const head = short < 126 ? 2 : short === 126 ? 4 : 10;
  if (b.length < head + 4) return null;
  const n = short < 126 ? short : short === 126 ? b.readUInt16BE(2) : Number(b.readBigUInt64BE(2));
  if (b.length < head + 4 + n) return null;
  if ((b[1]! & 0x80) === 0) throw new Error('unmasked client frame');
  const mask = b.subarray(head, head + 4);
  const payload = Buffer.from(b.subarray(head + 4, head + 4 + n));
  for (let i = 0; i < n; i++) payload[i]! ^= mask[i % 4]!;
  return { frame: { fin: (b[0]! & 0x80) !== 0, opcode: b[0]! & 0x0f, mask: mask.toString('hex'), payload }, size: head + 4 + n };
}

export interface FakeWs {
  url: string;
  peers: Peer[];
  close(): Promise<void>;
}

/** `answer` runs once the request is in; `frame` for each frame the client sends after it. */
export async function fakeWs(
  answer: (peer: Peer) => void = (p) => p.socket.write(switching(p.request)),
  frame: (peer: Peer, f: ClientFrame) => void = () => undefined,
): Promise<FakeWs> {
  const peers: Peer[] = [];
  const server = net.createServer((socket) => {
    const peer: Peer = { socket, request: '', frames: [] };
    peers.push(peer);
    let buffered = Buffer.alloc(0);
    socket.on('error', () => undefined);
    socket.on('data', (d: Buffer) => {
      buffered = Buffer.concat([buffered, d]);
      if (peer.request === '') {
        const end = buffered.indexOf('\r\n\r\n');
        if (end < 0) return;
        peer.request = buffered.toString('latin1', 0, end + 4);
        buffered = buffered.subarray(end + 4);
        answer(peer);
      }
      for (let next = takeFrame(buffered); next !== null; next = takeFrame(buffered)) {
        buffered = buffered.subarray(next.size);
        peer.frames.push(next.frame);
        frame(peer, next.frame);
      }
    });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  return {
    url: `ws://127.0.0.1:${(server.address() as net.AddressInfo).port}`,
    peers,
    close: () =>
      new Promise<void>((r) => {
        for (const p of peers) p.socket.destroy();
        server.close(() => r());
      }),
  };
}

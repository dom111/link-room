import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FramedPipe, maximumFrame } from '../src/index.ts';
import type { DataChannelLike } from '../src/index.ts';

// A data channel that hands what is sent to its other end, counts what it was given, and can be made to fill up.
class FakeChannel implements DataChannelLike {
  binaryType = 'blob';
  readyState = 'open';
  bufferedAmount = 0;
  bufferedAmountLowThreshold = 0;
  other!: FakeChannel;
  sent: number[] = [];
  holding = false;
  #listeners: Map<string, ((event: any) => void)[]> = new Map();

  send(data: ArrayBuffer): void {
    this.sent.push(data.byteLength);

    if (this.holding) {
      this.bufferedAmount += data.byteLength;
    }

    this.other.emit('message', { data });
  }

  drain(): void {
    this.bufferedAmount = 0;
    this.emit('bufferedamountlow', {});
  }

  close(): void {
    this.readyState = 'closed';
    this.emit('close', {});
  }

  addEventListener(type: string, listener: (event: any) => void): void {
    this.#listeners.set(type, [...(this.#listeners.get(type) ?? []), listener]);
  }

  emit(type: string, event: any): void {
    (this.#listeners.get(type) ?? []).forEach((listener) => listener(event));
  }
}

const pair = (): [FakeChannel, FakeChannel] => {
  const one = new FakeChannel(),
    two = new FakeChannel();

  one.other = two;
  two.other = one;

  return [one, two];
};

test('a message larger than a frame arrives whole, in frames no larger than allowed', () => {
  const [near, far] = pair(),
    sender = new FramedPipe(near),
    receiver = new FramedPipe(far),
    received: unknown[] = [],
    large = { text: 'é'.repeat(40_000), list: [1, 2, 3] };

  receiver.onMessage((message) => received.push(message));

  sender.send(large);
  sender.send('small');
  sender.send('');

  assert.deepEqual(received, [large, 'small', '']);
  assert.ok(near.sent.length > 5);
  assert.ok(near.sent.every((size) => size <= maximumFrame));
});

test('frames wait while the channel is full, and go when it drains', () => {
  const [near, far] = pair(),
    sender = new FramedPipe(near, { highWaterMark: 40_000 }),
    receiver = new FramedPipe(far),
    received: unknown[] = [];

  receiver.onMessage((message) => received.push(message));
  near.holding = true;

  sender.send('x'.repeat(200_000));

  assert.equal(received.length, 0);
  assert.ok(near.sent.length < 5);
  assert.equal(near.bufferedAmountLowThreshold, 10_000);

  while (received.length === 0) {
    near.drain();
  }

  assert.equal((received[0] as string).length, 200_000);
});

test('a pipe whose channel closes is closed, once, and its other end is left alone', () => {
  const [near, far] = pair(),
    sender = new FramedPipe(near),
    receiver = new FramedPipe(far);

  let closes = 0;

  receiver.onClose(() => closes++);
  far.close();
  receiver.close();

  assert.equal(closes, 1);
  assert.ok(receiver.closed);
  assert.throws(() => receiver.send('late'));
  assert.ok(!sender.closed);
});

test('messages of every size round a frame boundary arrive as sent', () => {
  const [near, far] = pair(),
    sender = new FramedPipe(near, { frame: 8 }),
    receiver = new FramedPipe(far, { frame: 8 }),
    received: unknown[] = [],
    // The JSON of a string of n characters is n + 2 bytes, and a frame of 8 carries 7.
    sent = [0, 4, 5, 6, 11, 12, 13, 19].map((length) => 'x'.repeat(length));

  receiver.onMessage((message) => received.push(message));
  sent.forEach((message) => sender.send(message));

  assert.deepEqual(received, sent);
  assert.ok(near.sent.every((size) => size >= 1 && size <= 8));
  assert.throws(() => new FramedPipe(near, { frame: 1 }), RangeError);
});

test('a peer that never ends a message, or sends too large a one, is cut off', () => {
  const [near, far] = pair(),
    receiver = new FramedPipe(far, { maximumMessage: 100_000 }),
    received: unknown[] = [];

  receiver.onMessage((message) => received.push(message));

  // Frames that each say more is to come, as a peer out to fill the host's memory would send.
  for (let frame = 0; frame < 20 && !receiver.closed; frame++) {
    far.emit('message', { data: new Uint8Array(16_384).buffer });
  }

  assert.ok(receiver.closed);
  assert.equal(far.readyState, 'closed');
  assert.deepEqual(received, []);

  const [one, two] = pair(),
    sender = new FramedPipe(one),
    small = new FramedPipe(two, { maximumMessage: 1000 });

  sender.send('x'.repeat(5000));

  assert.ok(small.closed);

  // Frames that carry nothing, or next to nothing, are counted for what holding them costs.
  for (const size of [1, 2]) {
    const [, end] = pair(),
      pipe = new FramedPipe(end, { maximumMessage: 1000 });

    for (let frame = 0; frame < 5000 && !pipe.closed; frame++) {
      end.emit('message', { data: new Uint8Array(size).buffer });
    }

    assert.equal(pipe.closed, size === 2);
  }

  // A message of exactly the most allowed arrives, and one over it is refused where it is sent.
  const [first, second] = pair(),
    limited = new FramedPipe(first, { maximumMessage: 50_000 }),
    taker = new FramedPipe(second, { maximumMessage: 50_000 }),
    whole: unknown[] = [];

  taker.onMessage((message) => whole.push(message));
  limited.send('x'.repeat(49_998));

  assert.equal((whole[0] as string).length, 49_998);
  assert.throws(() => limited.send('x'.repeat(49_999)), RangeError);
});

test('a control frame goes ahead of a message that is waiting, is never part of one, and is only sent when agreed', () => {
  const near = new FakeChannel(),
    far = new FakeChannel();

  near.other = far;
  far.other = near;

  const sender = new FramedPipe(near, { control: true }),
    receiver = new FramedPipe(far, { control: true }),
    messages: unknown[] = [],
    controls: number[][] = [];

  let activity = 0;

  receiver.onMessage((message) => messages.push(message));
  receiver.onControl((payload) => controls.push([...payload]));
  receiver.onActivity(() => activity++);

  // The channel is full, so most of a long message waits.
  near.holding = true;
  sender.send('x'.repeat(3 * 1024 * 1024));

  assert.ok(sender.buffered > 0);
  assert.deepEqual(messages, []);

  assert.ok(sender.sendControl(Uint8Array.from([7, 8, 9])));
  assert.deepEqual(controls, [[7, 8, 9]]);
  assert.deepEqual(messages, []);

  near.holding = false;

  while (sender.buffered > 0) {
    near.drain();
  }

  // The message arrived whole, with the control frame in the middle of it.
  assert.equal((messages[0] as string).length, 3 * 1024 * 1024);
  assert.ok(activity > 2);

  // An end that hasn't been told the other knows them sends none.
  const unaware = new FramedPipe(new FakeChannel());

  assert.equal(unaware.sendControl(Uint8Array.from([1])), false);
});

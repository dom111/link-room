import { after, before, test } from 'node:test';
import { WebSocketServer } from 'ws';
import assert from 'node:assert/strict';
import { MqttSignaller } from '../src/index.ts';
import {
  ask,
  broker,
  standing,
  topicFor,
  until,
  wait,
} from './support/servers.ts';
import type { Running } from './support/servers.ts';

// A real broker (Aedes), run here, so the packets written by hand are read by something that knows the protocol.
let server: Running;

before(async () => {
  server = await broker();
});

after(() => server.close());

test('an offer reaches the host and its answer comes back, through a broker', async () => {
  const topic = topicFor(),
    signaller = new MqttSignaller([server.url], { retry: 100 }),
    warnings: Error[] = [],
    host = signaller.listen(topic, async (offer) => `answer to ${offer}`, {
      onWarning: (error) => warnings.push(error),
    }),
    answer = await ask(signaller, topic, 'offer-1');

  host.close();

  assert.equal(answer, 'answer to offer-1');
  assert.deepEqual(warnings, []);
});

test('an offer longer than one length byte can say, and one with other alphabets in it, arrive whole', async () => {
  const topic = topicFor(),
    signaller = new MqttSignaller([server.url], { retry: 100 }),
    long = `${'x'.repeat(20_000)} 你好 ✓`,
    host = signaller.listen(topic, async (offer) => offer);

  assert.equal(await ask(signaller, topic, long), long);

  host.close();
});

test('a joiner that arrives before the host is answered once the host is there', async () => {
  const topic = topicFor(),
    signaller = new MqttSignaller([server.url], { retry: 50 }),
    answered = ask(signaller, topic, 'early');

  await wait(200);

  const host = signaller.listen(topic, async () => 'late host');

  assert.equal(await answered, 'late host');

  host.close();
});

test('two joiners each get their own answer, and one room hears nothing of another', async () => {
  const topic = topicFor(),
    signaller = new MqttSignaller([server.url], { retry: 100 }),
    heard: string[] = [],
    host = signaller.listen(topic, async (offer) => `for ${offer}`),
    other = signaller.listen(topicFor(), async (offer) => {
      heard.push(offer);

      return 'wrong room';
    });

  assert.deepEqual(
    await Promise.all([
      ask(signaller, topic, 'ann'),
      ask(signaller, topic, 'bob'),
    ]),
    ['for ann', 'for bob']
  );
  assert.deepEqual(heard, []);

  host.close();
  other.close();
});

test('a broker that is down is a warning, the count says so, and another is used', async () => {
  const topic = topicFor(),
    signaller = new MqttSignaller(['ws://127.0.0.1:1', server.url], {
      retry: 100,
    }),
    warnings: string[] = [],
    counts: string[] = [],
    host = signaller.listen(topic, async () => 'still here', {
      onWarning: (error) => warnings.push(error.message),
      onStatus: (status) => counts.push(standing(status)),
    });

  assert.equal(await ask(signaller, topic, 'anyone?'), 'still here');
  assert.ok(warnings.some((warning) => warning.includes('127.0.0.1:1')));
  await until(() => counts.at(-1) === '1 up, 1 failing, of 2');
  // Told where things stood at the start, before anything had connected.
  assert.equal(counts[0], '0 up, 0 failing, of 2');

  host.close();
});

test('a broker that sends what is not MQTT, or says no, is left and counted as failing', async () => {
  // One sends a packet whose length never ends, the other refuses the connection (CONNACK 5, not authorised).
  for (const [reply, warning] of [
    [[0x30, 0xff, 0xff, 0xff, 0xff], 'makes no sense'],
    [[0x20, 0x02, 0x00, 0x05], 'refused the connection (5)'],
  ] as const) {
    const fake = new WebSocketServer({ port: 0, host: '127.0.0.1' });

    await new Promise((resolve) => fake.on('listening', resolve));

    let connections = 0;

    fake.on('connection', (socket) => {
      connections++;
      socket.on('message', () => socket.send(Uint8Array.from(reply)));
    });

    const warnings: string[] = [],
      counts: string[] = [],
      host = new MqttSignaller(
        [`ws://127.0.0.1:${(fake.address() as { port: number }).port}`],
        { reconnect: 60_000 }
      ).listen(topicFor(), async () => null, {
        onWarning: (error) => warnings.push(error.message),
        onStatus: (status) => counts.push(standing(status)),
      });

    await until(() => counts.at(-1) === '0 up, 1 failing, of 1');

    assert.ok(
      warnings.some((text) => text.includes(warning)),
      warnings.join()
    );
    // It was never counted as a meeting place, and wasn't asked again straight away.
    assert.ok(!counts.some((count) => count.startsWith('1 up')));
    assert.equal(connections, 1);

    host.close();
    fake.clients.forEach((client) => client.terminate());
    await new Promise((resolve) => fake.close(resolve));
  }
});

test('an address that is no address, or has a password and no name, is turned down at once', () => {
  assert.throws(() => new MqttSignaller(['not an address']), TypeError);
  assert.throws(
    () => new MqttSignaller(['wss://:secret@broker.example']),
    TypeError
  );
  assert.doesNotThrow(
    () => new MqttSignaller(['wss://name:secret@broker.example'])
  );
});

test('a broker that sends thousands of small packets at once is read in the time it takes to read them', async () => {
  const fake = new WebSocketServer({ port: 0, host: '127.0.0.1' });

  await new Promise((resolve) => fake.on('listening', resolve));

  // A megabyte of ping replies in one message, then the reply to the connection.
  fake.on('connection', (socket) =>
    socket.once('message', () => {
      socket.send(
        new Uint8Array(1 << 20).map((_, at) => (at % 2 ? 0x00 : 0xd0))
      );
      socket.send(Uint8Array.from([0x20, 0x02, 0x00, 0x05]));
    })
  );

  const warnings: string[] = [],
    started = Date.now(),
    host = new MqttSignaller(
      [`ws://127.0.0.1:${(fake.address() as { port: number }).port}`],
      { reconnect: 60_000 }
    ).listen(topicFor(), async () => null, {
      onWarning: (error) => warnings.push(error.message),
    });

  await until(() => warnings.some((text) => text.includes('refused')));

  assert.ok(Date.now() - started < 2000, `${Date.now() - started} ms`);

  host.close();
  fake.clients.forEach((client) => client.terminate());
  await new Promise((resolve) => fake.close(resolve));
});

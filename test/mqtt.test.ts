import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { MqttSignaller } from '../src/index.ts';
import { ask, broker, topicFor, wait } from './support/servers.ts';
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
      onStatus: ({ reachable, total }) => counts.push(`${reachable}/${total}`),
    });

  assert.equal(await ask(signaller, topic, 'anyone?'), 'still here');
  assert.ok(warnings.some((warning) => warning.includes('127.0.0.1:1')));
  assert.deepEqual(counts, ['1/2']);

  host.close();
});

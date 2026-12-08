import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { NostrSignaller } from '../src/index.ts';
import {
  ask,
  relay,
  standing,
  topicFor,
  until,
  wait,
} from './support/servers.ts';
import type { Running } from './support/servers.ts';

// A relay run here that checks ids and signatures as a real one does, so a mistake in signing fails here too.
let server: Running & { events: number };

before(async () => {
  server = await relay();
});

after(() => server.close());

test('an offer reaches the host and its answer comes back, through a relay that checks signatures', async () => {
  const topic = topicFor(),
    signaller = new NostrSignaller([server.url], { retry: 100 }),
    warnings: Error[] = [],
    host = signaller.listen(topic, async (offer) => `answer to ${offer}`, {
      onWarning: (error) => warnings.push(error),
    }),
    answer = await ask(signaller, topic, 'offer-1', {
      onWarning: (error: Error) => warnings.push(error),
    });

  host.close();

  assert.equal(answer, 'answer to offer-1');
  // The relay accepted every event: none had a bad id or signature.
  assert.deepEqual(warnings, []);
  assert.ok(server.events >= 2);
});

test('a joiner that arrives before the host is answered once the host is there, as each try is a new event', async () => {
  const topic = topicFor(),
    signaller = new NostrSignaller([server.url], { retry: 50 }),
    warnings: Error[] = [],
    answered = ask(signaller, topic, 'early', {
      onWarning: (error: Error) => warnings.push(error),
    });

  await wait(200);

  const host = signaller.listen(topic, async () => 'late host');

  assert.equal(await answered, 'late host');
  assert.deepEqual(warnings, []);

  host.close();
});

test('two joiners each get their own answer, and one room hears nothing of another', async () => {
  const topic = topicFor(),
    signaller = new NostrSignaller([server.url], { retry: 100 }),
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

test('an offer sent through two relays is handed to the host once', async () => {
  const second = await relay(),
    topic = topicFor(),
    signaller = new NostrSignaller([server.url, second.url], { retry: 10_000 }),
    offers: string[] = [],
    host = signaller.listen(topic, async (offer) => {
      offers.push(offer);

      return 'once';
    });

  await wait(100);

  assert.equal(await ask(signaller, topic, 'twice over'), 'once');

  await wait(100);

  assert.deepEqual(offers, ['twice over']);

  host.close();
  await second.close();
});

test('a relay that is down is a warning, the count says so, and another is used', async () => {
  const topic = topicFor(),
    signaller = new NostrSignaller(['ws://127.0.0.1:1', server.url], {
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

test("a relay that takes the host's answers and passes none on does not stop a join through another", async () => {
  const swallows = await relay({
      drops: ({ content }) => content.includes('"answer"'),
    }),
    topic = topicFor(),
    // The one that swallows answers is first, so it is likely to be the one an offer comes by first.
    signaller = new NostrSignaller([swallows.url, server.url], { retry: 100 }),
    host = signaller.listen(topic, async () => 'by the other');

  await wait(100);

  assert.equal(await ask(signaller, topic, 'hello'), 'by the other');

  host.close();
  await swallows.close();
});

test("a relay that sends a made-up event under a real one's id does not keep the real one out", async () => {
  const forger = await relay({ forges: true }),
    topic = topicFor(),
    signaller = new NostrSignaller([forger.url], { retry: 100 }),
    host = signaller.listen(topic, async (offer) => `real ${offer}`);

  assert.equal(await ask(signaller, topic, 'offer'), 'real offer');

  host.close();
  await forger.close();
});

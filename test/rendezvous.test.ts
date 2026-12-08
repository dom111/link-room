import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import {
  CombinedSignaller,
  MqttSignaller,
  NostrSignaller,
  TrackerSignaller,
  publicRendezvous,
  signallerFor,
} from '../src/index.ts';
import { ask, broker, relay, topicFor, tracker } from './support/servers.ts';
import type { Running } from './support/servers.ts';

// One of each kind of meeting place, run here.
let trackers: Running, relays: Running, brokers: Running;

before(async () => {
  [trackers, relays, brokers] = await Promise.all([
    tracker(),
    relay(),
    broker(),
  ]);
});

after(() => Promise.all([trackers.close(), relays.close(), brokers.close()]));

test('an address says which kind of meeting place it is, and one that says nothing is a tracker', () => {
  assert.ok(signallerFor(['wss://a.example']) instanceof TrackerSignaller);
  assert.ok(
    signallerFor(['tracker+ws://a.example']) instanceof TrackerSignaller
  );
  assert.ok(signallerFor(['nostr+wss://a.example']) instanceof NostrSignaller);
  assert.ok(
    signallerFor(['mqtt+wss://a.example/mqtt']) instanceof MqttSignaller
  );
  assert.ok(
    signallerFor(['wss://a.example', 'nostr+wss://b.example']) instanceof
      CombinedSignaller
  );
  assert.ok(signallerFor(publicRendezvous) instanceof CombinedSignaller);

  for (const wrong of [
    'https://a.example',
    'gopher+wss://a.example',
    'a.example',
    '',
  ]) {
    assert.throws(() => signallerFor([wrong]), TypeError, wrong);
  }

  assert.throws(() => signallerFor([]), TypeError);
});

test('a host and a joiner meet through whichever kind they both name', async () => {
  const everything = [
    trackers.url,
    `nostr+${relays.url}`,
    `mqtt+${brokers.url}`,
  ];

  for (const shared of everything) {
    const topic = topicFor(),
      // The joiner knows one of the host's three, and one that isn't there.
      host = signallerFor(everything, { retry: 100 }).listen(
        topic,
        async (offer) => `${shared} heard ${offer}`
      );

    assert.equal(
      await ask(
        signallerFor([shared, 'nostr+ws://127.0.0.1:1'], { retry: 100 }),
        topic,
        'hello'
      ),
      `${shared} heard hello`
    );

    host.close();
  }
});

test('the count is of every meeting place of every kind, and falls when one goes', async () => {
  const gone = await relay(),
    counts: string[] = [],
    settled = (count: string): Promise<void> =>
      new Promise((resolve) => {
        const check = setInterval(() => {
          if (counts.at(-1) === count) {
            clearInterval(check);
            resolve();
          }
        }, 10);
      }),
    host = signallerFor(
      [
        trackers.url,
        `nostr+${gone.url}`,
        `mqtt+${brokers.url}`,
        'ws://127.0.0.1:1',
      ],
      { reconnect: 60_000 }
    ).listen(topicFor(), async () => null, {
      onStatus: ({ reachable, total }) => counts.push(`${reachable}/${total}`),
    });

  await settled('3/4');
  await gone.close();
  await settled('2/4');

  host.close();
});

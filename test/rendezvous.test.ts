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
import {
  ask,
  broker,
  relay,
  standing,
  topicFor,
  tracker,
  until,
} from './support/servers.ts';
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

test('the count is of every meeting place of every kind, from the start, and follows one that goes', async () => {
  const gone = await relay(),
    counts: string[] = [],
    places: { address: string; state: string }[][] = [],
    host = signallerFor(
      [
        trackers.url,
        `nostr+${gone.url}`,
        `mqtt+${brokers.url}`,
        'ws://127.0.0.1:1',
      ],
      { reconnect: 60_000 }
    ).listen(topicFor(), async () => null, {
      onStatus: (status) => {
        counts.push(standing(status));
        places.push(status.places);
      },
    });

  // All four are counted before any has connected, not only those of the first kind to report.
  assert.equal(counts[0], '0 up, 0 failing, of 4');
  assert.ok(counts.every((count) => count.endsWith('of 4')));

  await until(() => counts.at(-1) === '3 up, 1 failing, of 4');

  // And each by its address, as it would be given to `signallerFor`.
  assert.deepEqual(places.at(-1), [
    { address: trackers.url, state: 'reachable' },
    { address: 'ws://127.0.0.1:1', state: 'failing' },
    { address: `nostr+${gone.url}`, state: 'reachable' },
    { address: `mqtt+${brokers.url}/`, state: 'reachable' },
  ]);
  assert.ok(places[0].every(({ state }) => state === 'trying'));

  await gone.close();
  await until(() => counts.at(-1) === '2 up, 2 failing, of 4');

  host.close();
});

test('with nowhere to meet, the count says that all are failing', async () => {
  const counts: string[] = [],
    host = signallerFor(
      ['ws://127.0.0.1:1', 'nostr+ws://127.0.0.1:1', 'mqtt+ws://127.0.0.1:1'],
      {
        reconnect: 60_000,
      }
    ).listen(topicFor(), async () => null, {
      onStatus: (status) => counts.push(standing(status)),
    });

  await until(() => counts.at(-1) === '0 up, 3 failing, of 3');

  host.close();
});

test('whoever is told how things stand may throw, and nothing is left open or left untried for it', async () => {
  const again = await relay(),
    warnings: string[] = [];

  let told = 0;

  const host = signallerFor([trackers.url, `nostr+${again.url}`], {
    reconnect: 50,
  }).listen(topicFor(), async () => 'still answering', {
    onWarning: (error) => warnings.push(error.message),
    onStatus: () => {
      told++;

      throw new Error('thrown by whoever was told');
    },
  });

  // It started, though the first telling threw, and went on being told.
  await until(() => told >= 3);

  assert.ok(warnings.includes('thrown by whoever was told'));

  host.close();
  await again.close();
});

import { BroadcastChannelSignaller } from './BroadcastChannelSignaller.ts';
import { CombinedSignaller } from './CombinedSignaller.ts';
import { MqttSignaller } from './MqttSignaller.ts';
import { NostrSignaller, publicNostrRelays } from './NostrSignaller.ts';
import type { Signaller } from './Signaller.ts';
import { TrackerSignaller, publicTrackers } from './TrackerSignaller.ts';
import type { WebSocketConstructor } from './sockets.ts';

// A meeting place as one line of text, so that a list of them can go in a setting or a link whatever kinds are in it:
//
//   wss://tracker.example          a WebTorrent tracker, as is `tracker+wss://tracker.example`
//   nostr+wss://relay.example      a Nostr relay
//   mqtt+wss://broker.example/mqtt an MQTT broker
//   local                          other pages of this origin in this browser

const KINDS = ['tracker', 'nostr', 'mqtt'] as const,
  LOCAL = 'local';

type Kind = (typeof KINDS)[number];

/**
 * Where a room meets unless told otherwise: public trackers and public Nostr relays, which are two kinds of service
 * run by different people, so that one kind being down or filtered out doesn't stop a room being found.
 */
export const publicRendezvous: readonly string[] = [
  ...publicTrackers,
  ...publicNostrRelays.map((url) => `nostr+${url}`),
];

export type RendezvousOptions = {
  /** How long a joiner waits before offering again, in milliseconds. */
  retry?: number;
  /** How long to wait before reconnecting to a server that dropped, in milliseconds. */
  reconnect?: number;
  /** A `WebSocket` to use in place of the global one. */
  WebSocket?: WebSocketConstructor;
};

/** A signaller that meets at every address given, each written as above. */
export const signallerFor = (
  addresses: readonly string[] = publicRendezvous,
  options: RendezvousOptions = {}
): Signaller => {
  const urls: { [kind in Kind]: string[] } = {
      tracker: [],
      nostr: [],
      mqtt: [],
    },
    signallers: Signaller[] = [];

  let local = false;

  addresses.forEach((address) => {
    if (address === LOCAL) {
      local = true;

      return;
    }

    const [, kind = 'tracker', url] =
      /^(?:([a-z]+)\+)?(wss?:\/\/.+)$/.exec(address) ?? [];

    if (url === undefined || !KINDS.includes(kind as Kind)) {
      throw new TypeError(`"${address}" isn't a meeting place this knows.`);
    }

    urls[kind as Kind].push(url);
  });

  if (urls.tracker.length) {
    signallers.push(new TrackerSignaller(urls.tracker, options));
  }

  if (urls.nostr.length) {
    signallers.push(new NostrSignaller(urls.nostr, options));
  }

  if (urls.mqtt.length) {
    signallers.push(new MqttSignaller(urls.mqtt, options));
  }

  if (local) {
    signallers.push(new BroadcastChannelSignaller(options));
  }

  if (signallers.length === 0) {
    throw new TypeError('A room needs at least one meeting place.');
  }

  return signallers.length === 1
    ? signallers[0]!
    : new CombinedSignaller(signallers);
};

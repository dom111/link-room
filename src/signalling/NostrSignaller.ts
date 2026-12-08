import { schnorr } from '@noble/secp256k1';
import type {
  Signaller,
  SignallerEvents,
  SignallingSession,
} from './Signaller.ts';
import { hex, keepOpen } from './sockets.ts';
import type { WebSocketConstructor } from './sockets.ts';

// Signalling through Nostr relays.
//
// A relay takes signed events from anyone and hands each to whoever has asked for events like it (NIP-01,
// https://github.com/nostr-protocol/nips/blob/master/01.md). There are many public ones, run by different people,
// and they are not trackers, so they are a second way to meet where trackers are down or filtered out.
//
// Events here are of a kind in the ephemeral range (20000 to 29999), which a relay passes on and doesn't keep. The
// host asks for events tagged with the room's topic; a joiner sends its sealed offer in one, and asks for events
// tagged with the topic and a name it has made up, which is where the host sends the answer. Every event is signed
// with a key made for the session and thrown away: a relay needs a signature, and the room needs nothing from it, as
// what is carried is already sealed.

type Event = {
  id: string;
  pubkey: string;
  created_at: number;
  kind: number;
  tags: string[][];
  content: string;
  sig: string;
};

/**
 * Public relays that passed an offer and its answer when this was written. Nobody promises they stay up, so a room
 * listens on all of them and is found through any.
 */
export const publicNostrRelays: string[] = [
  'wss://nos.lol',
  'wss://relay.snort.social',
  'wss://relay.ditto.pub',
  'wss://yabu.me',
  'wss://relay.nostr.net',
  'wss://relay.mostro.network',
];

export type NostrSignallerOptions = {
  /** How long a joiner waits before offering again, in milliseconds. */
  retry?: number;
  /** How long to wait before reconnecting to a relay that dropped, in milliseconds: doubled each time, up to a minute. */
  reconnect?: number;
  /** A `WebSocket` to use in place of the global one. */
  WebSocket?: WebSocketConstructor;
};

const TAG = 'x',
  // Relays turn away events dated far from their own clock, and a subscription may be asked for what is recent.
  SKEW = 60,
  // How many events' ids are remembered, so that one coming from several relays is taken once.
  SEEN = 1024,
  now = (): number => Math.floor(Date.now() / 1000),
  kindOf = (topic: Uint8Array): number =>
    20_000 + ((((topic[0] ?? 0) << 8) | (topic[1] ?? 0)) % 10_000),
  signer = (): { secretKey: Uint8Array; pubkey: string } => {
    const { secretKey, publicKey } = schnorr.keygen();

    return { secretKey, pubkey: hex(publicKey) };
  },
  // An event's id is the SHA-256 of this list as JSON, and its signature is a BIP-340 one over the id.
  event = async (
    { secretKey, pubkey }: { secretKey: Uint8Array; pubkey: string },
    kind: number,
    tag: string,
    content: string
  ): Promise<string> => {
    const created_at = now(),
      tags = [[TAG, tag]],
      id = new Uint8Array(
        await crypto.subtle.digest(
          'SHA-256',
          new TextEncoder().encode(
            JSON.stringify([0, pubkey, created_at, kind, tags, content])
          )
        )
      );

    return JSON.stringify([
      'EVENT',
      {
        id: hex(id),
        pubkey,
        created_at,
        kind,
        tags,
        content,
        sig: hex(await schnorr.signAsync(id, secretKey)),
      } satisfies Event,
    ]);
  };

export class NostrSignaller implements Signaller {
  #urls: string[];
  #retry: number;
  #reconnect: number;
  #WebSocket: WebSocketConstructor;

  constructor(
    urls: string[],
    {
      retry = 5000,
      reconnect = 1000,
      WebSocket: WebSocketClass = globalThis.WebSocket,
    }: NostrSignallerOptions = {}
  ) {
    if (urls.length === 0) {
      throw new TypeError('A Nostr signaller needs at least one relay.');
    }

    this.#urls = urls;
    this.#retry = retry;
    this.#reconnect = reconnect;
    this.#WebSocket = WebSocketClass;
  }

  listen(
    topic: Uint8Array,
    onOffer: (offer: string) => Promise<string | null>,
    events: SignallerEvents = {}
  ): SignallingSession {
    const room = hex(topic),
      key = signer();

    return this.#session(topic, room, events, () => ({
      open: () => {},
      message: ({ from, offer }, send) => {
        if (typeof from !== 'string' || typeof offer !== 'string') {
          return;
        }

        onOffer(offer)
          .then(async (answer) => {
            if (answer !== null) {
              send(
                await event(
                  key,
                  kindOf(topic),
                  `${room}:${from}`,
                  JSON.stringify({ answer })
                )
              );
            }
          })
          .catch((error) => events.onWarning?.(error));
      },
      closed: () => {},
    }));
  }

  offer(
    topic: Uint8Array,
    offer: string,
    onAnswer: (answer: string) => void,
    events: SignallerEvents = {}
  ): SignallingSession {
    const room = hex(topic),
      from = hex(crypto.getRandomValues(new Uint8Array(8))),
      key = signer();

    // One event for each try, sent to every relay, so that the host takes an offer once however many relays carry
    //  it. The count makes each try's event a new one: a relay drops an event it has already seen.
    let count = 0;

    const sends = new Set<(data: string) => void>(),
      warn = (error: Error): void => events.onWarning?.(error),
      make = (): Promise<string> =>
        event(
          key,
          kindOf(topic),
          room,
          JSON.stringify({ from, offer, count: count++ })
        );

    let current = make();

    // Nobody may be listening yet, and a relay doesn't keep these, so the offer is said again until closed.
    const timer = setInterval(() => {
        const next = (current = make());

        sends.forEach((send) => next.then(send, warn));
      }, this.#retry),
      session = this.#session(topic, `${room}:${from}`, events, () => {
        let mine: ((data: string) => void) | undefined;

        return {
          open: (send) => {
            mine = send;
            sends.add(send);
            current.then(send, warn);
          },
          message: ({ answer }) => {
            if (typeof answer === 'string') {
              onAnswer(answer);
            }
          },
          closed: () => {
            if (mine) {
              sends.delete(mine);
            }
          },
        };
      });

    return {
      close: (): void => {
        clearInterval(timer);
        session.close();
      },
    };
  }

  // One socket to each relay, subscribed to the events tagged `tag`.
  #session(
    topic: Uint8Array,
    tag: string,
    events: SignallerEvents,
    role: () => {
      open(send: (data: string) => void): void;
      message(
        content: { from?: unknown; offer?: unknown; answer?: unknown },
        send: (data: string) => void
      ): void;
      closed(): void;
    }
  ): SignallingSession {
    const kind = kindOf(topic),
      // The same event comes from every relay that has it.
      seen = new Set<string>();

    return keepOpen(
      this.#urls,
      { WebSocket: this.#WebSocket, reconnect: this.#reconnect },
      events,
      (url) => {
        const subscription = hex(crypto.getRandomValues(new Uint8Array(8))),
          { open, message, closed } = role();

        let refused = false;

        return {
          open: (send): void => {
            send(
              JSON.stringify([
                'REQ',
                subscription,
                { kinds: [kind], [`#${TAG}`]: [tag], since: now() - SKEW },
              ])
            );
            open(send);
          },
          message: (data, send): void => {
            let parsed: unknown;

            try {
              parsed = JSON.parse(String(data));
            } catch {
              return;
            }

            if (!Array.isArray(parsed)) {
              return;
            }

            const [type, first, second, third] = parsed;

            // A relay says no to an event with `OK`, and to a subscription with `CLOSED`. Once is enough to hear.
            if (
              (type === 'OK' && second === false) ||
              (type === 'CLOSED' && first === subscription)
            ) {
              if (!refused) {
                refused = true;

                events.onWarning?.(
                  new Error(
                    `${url} refused: ${String(type === 'OK' ? third : second)}`
                  )
                );
              }

              return;
            }

            if (
              type !== 'EVENT' ||
              first !== subscription ||
              typeof second !== 'object' ||
              second === null
            ) {
              return;
            }

            const {
              id,
              kind: itsKind,
              tags,
              content,
            } = second as Partial<Event>;

            if (
              typeof id !== 'string' ||
              itsKind !== kind ||
              typeof content !== 'string' ||
              !Array.isArray(tags) ||
              !tags.some(
                (entry) =>
                  Array.isArray(entry) && entry[0] === TAG && entry[1] === tag
              ) ||
              seen.has(id)
            ) {
              return;
            }

            seen.add(id);

            if (seen.size > SEEN) {
              seen.delete(seen.values().next().value!);
            }

            let body: unknown;

            try {
              body = JSON.parse(content);
            } catch {
              return;
            }

            if (typeof body === 'object' && body !== null) {
              message(body, send);
            }
          },
          closed,
        };
      }
    );
  }
}

export default NostrSignaller;

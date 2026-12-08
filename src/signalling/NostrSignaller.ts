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
//
// A relay is believed about nothing. What it hands over is taken for its content alone, and the room decides what
// that is worth, so a relay that makes events up, or changes them, can waste a little time and no more.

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
export const publicNostrRelays: readonly string[] = [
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
  // One kind for every room, as the tag is what tells rooms apart. It is in the ephemeral range and, as far as the
  //  NIPs say, nobody else's.
  KIND = 21_717,
  // How many messages are remembered, so that one coming from several relays is taken once.
  SEEN = 256,
  // Nothing sent here is anything like this long, so a longer message isn't read or remembered.
  LONGEST = 64 * 1024,
  NAME = /^[0-9a-f]{16}$/,
  now = (): number => Math.floor(Date.now() / 1000),
  // The tag a room's events carry. The number is this wire format's version.
  tagOf = (topic: Uint8Array): string => `link-room/1/${hex(topic)}`,
  signer = (): { secretKey: Uint8Array; pubkey: string } => {
    const { secretKey, publicKey } = schnorr.keygen();

    return { secretKey, pubkey: hex(publicKey) };
  },
  // An event's id is the SHA-256 of this list as JSON, and its signature is a BIP-340 one over the id.
  event = async (
    { secretKey, pubkey }: { secretKey: Uint8Array; pubkey: string },
    tag: string,
    content: string
  ): Promise<string> => {
    const created_at = now(),
      tags = [[TAG, tag]],
      id = new Uint8Array(
        await crypto.subtle.digest(
          'SHA-256',
          new TextEncoder().encode(
            JSON.stringify([0, pubkey, created_at, KIND, tags, content])
          )
        )
      );

    return JSON.stringify([
      'EVENT',
      {
        id: hex(id),
        pubkey,
        created_at,
        kind: KIND,
        tags,
        content,
        sig: hex(await schnorr.signAsync(id, secretKey)),
      } satisfies Event,
    ]);
  };

type Content = { from?: unknown; offer?: unknown; answer?: unknown };

export class NostrSignaller implements Signaller {
  #urls: readonly string[];
  #retry: number;
  #reconnect: number;
  #WebSocket: WebSocketConstructor;

  constructor(
    urls: readonly string[],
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
    const room = tagOf(topic),
      key = signer();

    return this.#session(room, events, ({ from, offer }, publish) => {
      // The name becomes part of a tag, so it is held to what a joiner here would make up.
      if (
        typeof from !== 'string' ||
        !NAME.test(from) ||
        typeof offer !== 'string'
      ) {
        return;
      }

      onOffer(offer)
        .then(async (answer) => {
          if (answer !== null) {
            // To every relay, not only the one the offer came by: that one may take events and not pass them on.
            publish(
              await event(key, `${room}/${from}`, JSON.stringify({ answer }))
            );
          }
        })
        .catch((error) => events.onWarning?.(error));
    });
  }

  offer(
    topic: Uint8Array,
    offer: string,
    onAnswer: (answer: string) => void,
    events: SignallerEvents = {}
  ): SignallingSession {
    const room = tagOf(topic),
      from = hex(crypto.getRandomValues(new Uint8Array(8))),
      key = signer(),
      warn = (error: Error): void => events.onWarning?.(error);

    // One event for each try, sent to every relay. The count makes each try's event a new one: a relay drops an
    //  event it has already seen.
    let count = 0;

    const make = (): Promise<string> => {
      const made = event(
        key,
        room,
        JSON.stringify({ from, offer, count: count++ })
      );

      // Whoever sends it hears of a failure. This is for when nobody does.
      made.catch(() => {});

      return made;
    };

    let current = make();

    const session = this.#session(
        `${room}/${from}`,
        events,
        ({ answer }) => {
          if (typeof answer === 'string') {
            onAnswer(answer);
          }
        },
        (send) => current.then(send, warn)
      ),
      // Nobody may be listening yet, and a relay doesn't keep these, so the offer is said again until closed.
      timer = setInterval(() => {
        current = make();
        current.then(session.publish, warn);
      }, this.#retry);

    return {
      close: (): void => {
        clearInterval(timer);
        session.close();
      },
    };
  }

  // One socket to each relay, subscribed to the events tagged `tag`. `publish` sends to every relay that is open.
  #session(
    tag: string,
    events: SignallerEvents,
    message: (content: Content, publish: (data: string) => void) => void,
    opened: (send: (data: string) => void) => void = () => {}
  ): SignallingSession & { publish(data: string): void } {
    // The same message comes from every relay that has it. It is known by what it says, not by the id it came
    //  with, which is the relay's word and nothing more.
    const seen = new Set<string>(),
      sends = new Set<(data: string) => void>(),
      publish = (data: string): void => sends.forEach((send) => send(data)),
      session = keepOpen(
        this.#urls,
        {
          WebSocket: this.#WebSocket,
          reconnect: this.#reconnect,
          prefix: 'nostr+',
        },
        events,
        (url, wire) => {
          const subscription = hex(crypto.getRandomValues(new Uint8Array(8)));

          let refused = false;

          return {
            open: (): void => {
              wire.send(
                JSON.stringify([
                  'REQ',
                  subscription,
                  { kinds: [KIND], [`#${TAG}`]: [tag] },
                ])
              );
              sends.add(wire.send);
              opened(wire.send);
            },
            message: (data): void => {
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

              // A relay counts as a meeting place once it has said the subscription stands: `EOSE` is "that is all
              //  there was", which for events that aren't kept comes at once.
              if (
                (type === 'EOSE' || type === 'EVENT') &&
                first === subscription
              ) {
                wire.up();
              }

              // A relay that won't keep the subscription is no use: it is left, and tried again later.
              if (type === 'CLOSED' && first === subscription) {
                events.onWarning?.(
                  new Error(`${url} refused: ${String(second)}`)
                );
                wire.drop();

                return;
              }

              // A relay says no to an event with `OK`. Once is enough to hear.
              if (type === 'OK' && second === false) {
                if (!refused) {
                  refused = true;

                  events.onWarning?.(
                    new Error(`${url} refused: ${String(third)}`)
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

              const { kind, tags, content } = second as Partial<Event>;

              if (
                kind !== KIND ||
                typeof content !== 'string' ||
                content.length > LONGEST ||
                !Array.isArray(tags) ||
                !tags.some(
                  (entry) =>
                    Array.isArray(entry) && entry[0] === TAG && entry[1] === tag
                ) ||
                seen.has(content)
              ) {
                return;
              }

              let body: unknown;

              try {
                body = JSON.parse(content);
              } catch {
                return;
              }

              if (typeof body !== 'object' || body === null) {
                return;
              }

              seen.add(content);

              if (seen.size > SEEN) {
                seen.delete(seen.values().next().value!);
              }

              message(body, publish);
            },
            closed: (): void => {
              sends.delete(wire.send);
            },
          };
        }
      );

    return { close: session.close, publish };
  }
}

export default NostrSignaller;

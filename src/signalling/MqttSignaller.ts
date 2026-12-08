import type {
  Signaller,
  SignallerEvents,
  SignallingSession,
} from './Signaller.ts';
import { hex, keepOpen } from './sockets.ts';
import type { WebSocketConstructor } from './sockets.ts';

// Signalling through MQTT brokers, over WebSockets.
//
// A broker hands each message published on a topic to whoever is subscribed to it, and keeps nothing (MQTT 3.1.1,
// https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html). The host subscribes to the room's topic; a
// joiner publishes its sealed offer there and subscribes to a topic under it with a name it has made up, which is
// where the host publishes the answer. Anyone can run a broker, and some are open to the public for trying things
// out.
//
// Topics are `link-room/1/<the room's topic>`, where the number is this wire format's version.
//
// Only what that takes is written here: connect, subscribe, publish and ping, all at quality of service 0, which is
// "at most once" and all that an offer said again every few seconds needs.

/**
 * Brokers that are open to anyone. Their owners offer them for testing and promise nothing, so they are not among
 * the defaults: name them, or a broker of your own, to use them.
 */
export const publicMqttBrokers: readonly string[] = [
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://test.mosquitto.org:8081/mqtt',
  'wss://public:public@public.cloud.shiftr.io',
];

export type MqttSignallerOptions = {
  /** How long a joiner waits before offering again, in milliseconds. */
  retry?: number;
  /** How long to wait before reconnecting to a broker that dropped, in milliseconds: doubled each time, up to a minute. */
  reconnect?: number;
  /** A `WebSocket` to use in place of the global one. */
  WebSocket?: WebSocketConstructor;
};

const CONNECT = 0x10,
  CONNACK = 0x20,
  PUBLISH = 0x30,
  SUBSCRIBE = 0x82,
  SUBACK = 0x90,
  PINGREQ = 0xc0,
  // Seconds without a packet after which a broker may drop the connection. A ping is sent at half that.
  KEEP_ALIVE = 60,
  // No packet here is anything like this long, so a longer one is a broker gone wrong.
  LONGEST = 1 << 20,
  encoder = new TextEncoder(),
  decoder = new TextDecoder(),
  join = (...parts: (Uint8Array | number[])[]): Uint8Array => {
    const out = new Uint8Array(
      parts.reduce((sum, part) => sum + part.length, 0)
    );

    let at = 0;

    parts.forEach((part) => {
      out.set(part, at);
      at += part.length;
    });

    return out;
  },
  // A string as MQTT writes one: its length in two bytes, then its bytes.
  text = (value: string): Uint8Array => {
    const bytes = encoder.encode(value);

    if (bytes.length > 0xffff) {
      throw new RangeError('An MQTT string is at most 65535 bytes.');
    }

    return join([bytes.length >> 8, bytes.length & 0xff], bytes);
  },
  // A packet: its type, the length of the rest in seven bits to a byte with the low bits first, then the rest.
  packet = (type: number, ...parts: (Uint8Array | number[])[]): Uint8Array => {
    const body = join(...parts),
      size: number[] = [];

    let left = body.length;

    do {
      const byte = left % 128;

      left = Math.floor(left / 128);
      size.push(left > 0 ? byte | 0x80 : byte);
    } while (left > 0);

    return join([type], size, body);
  };

type Login = { username: string; password: string };

type Content = { from?: unknown; offer?: unknown; answer?: unknown };

type Publish = (topic: string, payload: string) => void;

const NAME = /^[0-9a-f]{16}$/,
  topicOf = (topic: Uint8Array): string => `link-room/1/${hex(topic)}`;

export class MqttSignaller implements Signaller {
  // Each broker's address as a socket will take it, and the name and password that were in it, which are for the
  //  broker and not for the socket.
  #logins: Map<string, Login>;
  #retry: number;
  #reconnect: number;
  #WebSocket: WebSocketConstructor;

  constructor(
    urls: readonly string[],
    {
      retry = 5000,
      reconnect = 1000,
      WebSocket: WebSocketClass = globalThis.WebSocket,
    }: MqttSignallerOptions = {}
  ) {
    if (urls.length === 0) {
      throw new TypeError('An MQTT signaller needs at least one broker.');
    }

    this.#logins = new Map(
      urls.map((address) => {
        let url: URL, login: Login;

        try {
          url = new URL(address);
          login = {
            username: decodeURIComponent(url.username),
            password: decodeURIComponent(url.password),
          };
        } catch {
          throw new TypeError(`"${address}" isn't a broker's address.`);
        }

        // MQTT has no password without a name.
        if (login.password && !login.username) {
          throw new TypeError(`"${address}" has a password and no name.`);
        }

        url.username = '';
        url.password = '';

        return [url.href, login];
      })
    );
    this.#retry = retry;
    this.#reconnect = reconnect;
    this.#WebSocket = WebSocketClass;
  }

  listen(
    topic: Uint8Array,
    onOffer: (offer: string) => Promise<string | null>,
    events: SignallerEvents = {}
  ): SignallingSession {
    const room = topicOf(topic);

    return this.#session(room, events, () => ({
      ready: () => {},
      message: ({ from, offer }, publish) => {
        // The name becomes part of a topic, so it is held to what a joiner here would make up.
        if (
          typeof from !== 'string' ||
          !NAME.test(from) ||
          typeof offer !== 'string'
        ) {
          return;
        }

        onOffer(offer).then(
          (answer) => {
            if (answer !== null) {
              publish(`${room}/${from}`, JSON.stringify({ answer }));
            }
          },
          (error) => events.onWarning?.(error)
        );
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
    const room = topicOf(topic),
      from = hex(crypto.getRandomValues(new Uint8Array(8))),
      said = JSON.stringify({ from, offer });

    return this.#session(`${room}/${from}`, events, () => {
      let timer: ReturnType<typeof setInterval> | undefined;

      return {
        ready: (publish) => {
          // Nobody may be listening yet, and a broker doesn't keep these, so the offer is said again until closed.
          clearInterval(timer);
          publish(room, said);
          timer = setInterval(() => publish(room, said), this.#retry);
        },
        message: ({ answer }) => {
          if (typeof answer === 'string') {
            onAnswer(answer);
          }
        },
        closed: () => clearInterval(timer),
      };
    });
  }

  // One connection to each broker, subscribed to `subscribed`.
  #session(
    subscribed: string,
    events: SignallerEvents,
    role: () => {
      /** The subscription is in place. */
      ready(publish: Publish): void;
      message(content: Content, publish: Publish): void;
      closed(): void;
    }
  ): SignallingSession {
    return keepOpen(
      [...this.#logins.keys()],
      {
        WebSocket: this.#WebSocket,
        reconnect: this.#reconnect,
        protocols: 'mqtt',
        binary: true,
        prefix: 'mqtt+',
      },
      events,
      (url, wire) => {
        const { ready, message, closed } = role(),
          { username, password } = this.#logins.get(url)!,
          publish: Publish = (topic, payload) =>
            wire.send(packet(PUBLISH, text(topic), encoder.encode(payload))),
          // A broker that says no is left, and tried again later like one that dropped.
          refuse = (what: string): void => {
            gone = true;
            events.onWarning?.(new Error(`${url} refused ${what}.`));
            wire.drop();
          };

        let ping: ReturnType<typeof setInterval> | undefined,
          // Packets needn't line up with the socket's messages, so what has arrived is kept until a whole one has.
          pending: Uint8Array = new Uint8Array(0),
          gone = false;

        return {
          open: (): void => {
            wire.send(
              packet(
                CONNECT,
                text('MQTT'),
                // Protocol level 4 is MQTT 3.1.1. The flags ask for a clean session, and say which of a name and
                //  a password follow.
                [
                  4,
                  0x02 | (username ? 0x80 : 0) | (password ? 0x40 : 0),
                  KEEP_ALIVE >> 8,
                  KEEP_ALIVE & 0xff,
                ],
                // A client's name, which a broker need only take if it is 23 letters and digits or fewer.
                text(`lr${hex(crypto.getRandomValues(new Uint8Array(10)))}`),
                username ? text(username) : [],
                password ? text(password) : []
              )
            );

            ping = setInterval(
              () => wire.send(packet(PINGREQ)),
              (KEEP_ALIVE / 2) * 1000
            );
          },
          message: (data): void => {
            if (!(data instanceof ArrayBuffer)) {
              return;
            }

            const bytes = join(pending, new Uint8Array(data));

            // Where the next packet starts. What is left after the last whole one is kept for next time, in one
            //  copy, however many packets there were.
            let start = 0;

            pending = new Uint8Array(0);

            while (!gone) {
              // The length of the rest, which is up to four bytes after the type.
              let length = 0,
                at = 1,
                whole = false;

              for (; start + at < bytes.length && at <= 4; at++) {
                length += (bytes[start + at]! & 0x7f) * 128 ** (at - 1);

                if (!(bytes[start + at]! & 0x80)) {
                  whole = true;
                  at++;

                  break;
                }
              }

              if (length > LONGEST || (!whole && at > 4)) {
                gone = true;

                throw new Error(`${url} sent a packet that makes no sense.`);
              }

              if (!whole || bytes.length < start + at + length) {
                pending = bytes.slice(start);

                return;
              }

              const type = bytes[start]! & 0xf0,
                flags = bytes[start]! & 0x0f,
                body = bytes.subarray(start + at, start + at + length);

              start += at + length;

              if (type === CONNACK) {
                if (body[1] !== 0) {
                  return refuse(`the connection (${body[1]})`);
                }

                // Packet 1, one topic, quality of service 0.
                wire.send(packet(SUBSCRIBE, [0, 1], text(subscribed), [0]));
              } else if (type === SUBACK) {
                if (body[2] === 0x80) {
                  return refuse('the subscription');
                }

                wire.up();
                ready(publish);
              } else if (type === PUBLISH) {
                const size = (body[0]! << 8) | body[1]!,
                  topic = decoder.decode(body.subarray(2, 2 + size)),
                  // A message at a quality of service above 0 has a packet number before its payload. None was
                  //  asked for, so this is only for a broker that does it anyway.
                  skip = flags & 0x06 ? 2 : 0;

                if (topic !== subscribed) {
                  continue;
                }

                let content: unknown;

                try {
                  content = JSON.parse(
                    decoder.decode(body.subarray(2 + size + skip))
                  );
                } catch {
                  continue;
                }

                if (typeof content === 'object' && content !== null) {
                  message(content, publish);
                }
              }
            }
          },
          closed: (): void => {
            gone = true;
            clearInterval(ping);
            closed();
          },
        };
      }
    );
  }
}

export default MqttSignaller;

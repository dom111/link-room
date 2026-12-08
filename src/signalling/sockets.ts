import type {
  MeetingPlace,
  SignallerEvents,
  SignallingSession,
  SignallerStatus,
} from './Signaller.ts';

// What the signallers that meet at a WebSocket server share: one socket to each address, kept open until closed,
// reconnected with a growing wait when it drops, and a count of how many are of use now.

export type WebSocketConstructor = new (
  url: string,
  protocols?: string | string[]
) => WebSocket;

export type Wire = {
  send(data: string | Uint8Array): void;
  /** The server has taken what it was asked to: it counts as a meeting place from now. */
  up(): void;
  /** Gives the connection up, as after a refusal. It is tried again later, like one that dropped. */
  drop(): void;
};

export type Line = {
  /** The socket is open: say what there is to say. */
  open(): void;
  /** Something arrived. Throwing gives the connection up. */
  message(data: unknown): void;
  /** The socket has gone, or the session has closed: stop any timers. May be called more than once. */
  closed(): void;
};

export type SocketOptions = {
  WebSocket: WebSocketConstructor;
  /** How long to wait before reconnecting, in milliseconds: doubled each time, up to a minute. */
  reconnect: number;
  protocols?: string | string[];
  binary?: boolean;
  /** What goes before each address to say what kind of meeting place it is, as `signallerFor` reads them. */
  prefix?: string;
};

// How long a connection has to last before the next wait starts from the beginning again. A server that takes a
//  connection and drops it straight away is otherwise asked again every second for good.
const SETTLED = 30_000;

export const keepOpen = (
  urls: readonly string[],
  {
    WebSocket: WebSocketClass,
    reconnect,
    protocols,
    binary = false,
    prefix = '',
  }: SocketOptions,
  { onWarning, onStatus }: SignallerEvents,
  line: (url: string, wire: Wire) => Line
): SignallingSession => {
  let closed = false,
    reachable = 0,
    failing = 0;

  const places: MeetingPlace[] = urls.map((url) => ({
    address: `${prefix}${url}`,
    state: 'trying',
  }));

  const status = (): void => {
      // What closes because the session was closed is nobody's news.
      if (closed) {
        return;
      }

      // Whoever is told may throw, and that mustn't stop a connection being counted or tried again.
      try {
        onStatus?.({
          reachable,
          failing,
          total: urls.length,
          places: places.map((place) => ({ ...place })),
        } satisfies SignallerStatus);
      } catch (error) {
        try {
          onWarning?.(error as Error);
        } catch {
          // Nothing more can be done for it.
        }
      }
    },
    closers = urls.map((url, index) => {
      let socket: WebSocket | null = null,
        timer: ReturnType<typeof setTimeout> | undefined,
        settled: ReturnType<typeof setTimeout> | undefined,
        delay = reconnect,
        current: Line | null = null,
        // Whether this address is counted as reachable, or as failing. It is neither while first being tried.
        counted: 'reachable' | 'failing' | null = null;

      const count = (as: 'reachable' | 'failing'): void => {
          if (counted === as) {
            return;
          }

          if (counted === 'reachable') {
            reachable--;
          }

          if (counted === 'failing') {
            failing--;
          }

          counted = as;
          places[index]!.state = as;

          if (as === 'reachable') {
            reachable++;
          } else {
            failing++;
          }

          status();
        },
        retry = (): void => {
          clearTimeout(timer);

          timer = setTimeout(connect, delay);
          delay = Math.min(delay * 2, 60_000);
        },
        connect = (): void => {
          if (closed) {
            return;
          }

          let mine: WebSocket;

          try {
            mine = socket =
              protocols === undefined
                ? new WebSocketClass(url)
                : new WebSocketClass(url, protocols);
          } catch (error) {
            onWarning?.(error as Error);
            count('failing');
            retry();

            return;
          }

          if (binary) {
            mine.binaryType = 'arraybuffer';
          }

          // Whether this socket is still the one in use. It stops being so as soon as it is given up, without
          //  waiting to hear that it has closed, which a server may never say.
          let dead = false;

          const live = (): boolean => !closed && !dead && socket === mine,
            lost = (): void => {
              if (!live()) {
                return;
              }

              dead = true;
              clearTimeout(settled);
              each.closed();
              mine.close();
              onWarning?.(new Error(`Lost the connection to ${url}.`));
              count('failing');
              retry();
            },
            each = line(url, {
              send: (data) => {
                if (live() && mine.readyState === 1) {
                  mine.send(data as string);
                }
              },
              up: () => {
                if (live() && mine.readyState === 1) {
                  count('reachable');
                }
              },
              drop: lost,
            });

          current = each;

          mine.onopen = (): void => {
            if (!live()) {
              return;
            }

            settled = setTimeout(() => {
              delay = reconnect;
            }, SETTLED);

            each.open();
          };

          mine.onmessage = ({ data }: MessageEvent): void => {
            if (!live()) {
              return;
            }

            try {
              each.message(data);
            } catch (error) {
              // Whatever is on the other end isn't speaking the protocol, so nothing more from it is read.
              onWarning?.(error as Error);
              lost();
            }
          };

          mine.onclose = lost;

          // A failure to connect closes the socket too, which is where it is handled.
          mine.onerror = (): void => {};
        };

      connect();

      return (): void => {
        clearTimeout(timer);
        clearTimeout(settled);
        current?.closed();
        socket?.close();
      };
    });

  // Where things stand before anything has connected, so that whoever is told has the whole count from the start.
  status();

  return {
    close: (): void => {
      closed = true;
      closers.forEach((close) => close());
    },
  };
};

export const hex = (bytes: Uint8Array): string =>
  Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');

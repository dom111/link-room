import type {
  SignallerEvents,
  SignallingSession,
  SignallerStatus,
} from './Signaller.ts';

// What the signallers that meet at a WebSocket server share: one socket to each address, kept open until closed,
// reconnected with a growing wait when it drops, and a count of how many are open now.

export type WebSocketConstructor = new (
  url: string,
  protocols?: string | string[]
) => WebSocket;

export type Line = {
  /** The socket is open: say what there is to say. */
  open(send: (data: string | Uint8Array) => void): void;
  /** Something arrived. */
  message(data: unknown, send: (data: string | Uint8Array) => void): void;
  /** The socket has gone, or the session has closed: stop any timers. */
  closed(): void;
};

export type SocketOptions = {
  WebSocket: WebSocketConstructor;
  /** How long to wait before reconnecting, in milliseconds: doubled each time, up to a minute. */
  reconnect: number;
  protocols?: string | string[];
  binary?: boolean;
};

export const keepOpen = (
  urls: string[],
  {
    WebSocket: WebSocketClass,
    reconnect,
    protocols,
    binary = false,
  }: SocketOptions,
  { onWarning, onStatus }: SignallerEvents,
  line: (url: string) => Line
): SignallingSession => {
  let closed = false,
    reachable = 0;

  const status = (change: number): void => {
      reachable += change;

      // What closes because the session was closed is nobody's news.
      if (closed) {
        return;
      }

      onStatus?.({ reachable, total: urls.length } satisfies SignallerStatus);
    },
    closers = urls.map((url) => {
      let socket: WebSocket | null = null,
        timer: ReturnType<typeof setTimeout> | undefined,
        delay = reconnect,
        current: Line | null = null,
        open = false;

      const retry = (): void => {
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
            retry();

            return;
          }

          if (binary) {
            mine.binaryType = 'arraybuffer';
          }

          const each = line(url),
            send = (data: string | Uint8Array): void => {
              if (mine.readyState === 1) {
                mine.send(data as string);
              }
            };

          current = each;

          mine.onopen = (): void => {
            delay = reconnect;
            open = true;
            status(1);
            each.open(send);
          };

          mine.onmessage = ({ data }: MessageEvent): void => {
            try {
              each.message(data, send);
            } catch (error) {
              onWarning?.(error as Error);
            }
          };

          mine.onclose = (): void => {
            each.closed();

            if (open) {
              open = false;
              status(-1);
            }

            if (closed) {
              return;
            }

            onWarning?.(new Error(`Lost the connection to ${url}.`));
            retry();
          };

          // A failure to connect closes the socket too, which is where it is handled.
          mine.onerror = (): void => {};
        };

      connect();

      return (): void => {
        clearTimeout(timer);
        current?.closed();
        socket?.close();
      };
    });

  return {
    close: (): void => {
      closed = true;
      closers.forEach((close) => close());
    },
  };
};

export const hex = (bytes: Uint8Array): string =>
  Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');

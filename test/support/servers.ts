import { schnorr } from '@noble/secp256k1';
import { Aedes } from 'aedes';
import { WebSocketServer, createWebSocketStream } from 'ws';
import type { WebSocket } from 'ws';
// @ts-ignore: the reference tracker has no types.
import { Server } from 'bittorrent-tracker';

export type Running = { url: string; close(): Promise<void> };

const listening = (server: WebSocketServer): Promise<string> =>
    new Promise((resolve) =>
      server.on('listening', () =>
        resolve(`ws://127.0.0.1:${(server.address() as { port: number }).port}`)
      )
    ),
  shut = (server: WebSocketServer): Promise<void> =>
    new Promise((resolve) => {
      server.clients.forEach((client) => client.terminate());
      server.close(() => resolve());
    }),
  bytes = (text: string): Uint8Array =>
    Uint8Array.from(Buffer.from(text, 'hex'));

/** The reference WebTorrent tracker. */
export const tracker = async (): Promise<Running> => {
  const server = new Server({
    udp: false,
    http: false,
    ws: true,
    stats: false,
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

  return {
    url: `ws://127.0.0.1:${server.ws.address().port}`,
    close: () => new Promise((resolve) => server.close(() => resolve())),
  };
};

/**
 * A Nostr relay as far as NIP-01 goes for events that aren't kept: it checks each event's id and signature as a real
 * relay does, turns away one it has seen, and passes the rest to the subscriptions whose filter they fit.
 */
export const relay = async ({
  drops = () => false,
  forges = false,
}: {
  /** Events it says it has taken and passes to nobody. */
  drops?: (event: { content: string }) => boolean;
  /** Whether it sends a made-up event under each real one's id first. */
  forges?: boolean;
} = {}): Promise<Running & { events: number }> => {
  const server = new WebSocketServer({ port: 0, host: '127.0.0.1' }),
    subscriptions = new Map<WebSocket, Map<string, any>>(),
    seen = new Set<string>(),
    running = {
      url: await listening(server),
      close: () => shut(server),
      events: 0,
    };

  server.on('connection', (socket) => {
    subscriptions.set(socket, new Map());
    socket.on('close', () => subscriptions.delete(socket));

    socket.on('message', async (data) => {
      const [type, first, second] = JSON.parse(String(data));

      if (type === 'REQ') {
        subscriptions.get(socket)!.set(first, second);
        socket.send(JSON.stringify(['EOSE', first]));

        return;
      }

      if (type !== 'EVENT') {
        return;
      }

      const event = first,
        refuse = (why: string): void =>
          socket.send(JSON.stringify(['OK', event.id, false, why])),
        id = Buffer.from(
          await crypto.subtle.digest(
            'SHA-256',
            new TextEncoder().encode(
              JSON.stringify([
                0,
                event.pubkey,
                event.created_at,
                event.kind,
                event.tags,
                event.content,
              ])
            )
          )
        ).toString('hex');

      if (id !== event.id) {
        return refuse('invalid: bad event id');
      }

      if (
        !(await schnorr.verifyAsync(
          bytes(event.sig),
          bytes(id),
          bytes(event.pubkey)
        ))
      ) {
        return refuse('invalid: bad signature');
      }

      if (Math.abs(event.created_at - Date.now() / 1000) > 120) {
        return refuse('invalid: created_at too far from now');
      }

      if (seen.has(id)) {
        return refuse('duplicate: already have this event');
      }

      seen.add(id);
      running.events++;
      socket.send(JSON.stringify(['OK', id, true, '']));

      if (drops(event)) {
        return;
      }

      subscriptions.forEach((filters, client) =>
        filters.forEach((filter, name) => {
          const fits =
            (!filter.kinds || filter.kinds.includes(event.kind)) &&
            (!filter.since || event.created_at >= filter.since) &&
            Object.entries(filter)
              .filter(([key]) => key.startsWith('#'))
              .every(([key, values]) =>
                event.tags.some(
                  ([tag, value]: string[]) =>
                    tag === key.slice(1) &&
                    (values as string[]).includes(value!)
                )
              );

          if (fits && forges) {
            client.send(
              JSON.stringify([
                'EVENT',
                name,
                { ...event, content: '{"made":"up"}' },
              ])
            );
          }

          if (fits) {
            client.send(JSON.stringify(['EVENT', name, event]));
          }
        })
      );
    });
  });

  return running;
};

/** A real MQTT broker (Aedes), over WebSockets. */
export const broker = async (): Promise<Running> => {
  const aedes = await Aedes.createBroker(),
    server = new WebSocketServer({ port: 0, host: '127.0.0.1' });

  server.on('connection', (socket) =>
    aedes.handle(createWebSocketStream(socket))
  );

  return {
    url: await listening(server),
    close: async () => {
      await shut(server);
      await new Promise<void>((resolve) => aedes.close(() => resolve()));
    },
  };
};

export const topicFor = (): Uint8Array =>
  crypto.getRandomValues(new Uint8Array(20));

/** An offer sent through `signaller` until its first answer. */
export const ask = (
  signaller: { offer: Function },
  topic: Uint8Array,
  offer: string,
  events = {}
): Promise<string> =>
  new Promise((resolve) => {
    const session = signaller.offer(
      topic,
      offer,
      (text: string) => {
        session.close();
        resolve(text);
      },
      events
    );
  });

export const wait = (milliseconds: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, milliseconds));

/** Waits until `check` is true. */
export const until = async (check: () => boolean): Promise<void> => {
  while (!check()) {
    await wait(10);
  }
};

export const standing = ({
  reachable,
  failing,
  total,
}: {
  reachable: number;
  failing: number;
  total: number;
}): string => `${reachable} up, ${failing} failing, of ${total}`;

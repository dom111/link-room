# link-room

Rooms between browsers, joined by a link, over WebRTC data channels. One page hosts; the others join it and get a
connection straight to the host. There is no server to run.

```bash
npm install link-room
```

It is written for browsers. It runs in Node too if you pass in an `RTCPeerConnection`, which has only been tried with
`node-datachannel`. The first game built on it is [js-shithead](https://github.com/dom111/js-shithead).

```ts
import {
  hostRoom,
  joinRoom,
  readRoomLink,
  roomLink,
  signallerFor,
} from 'link-room';
import { Transport } from 'link-room/transport';

// The host
const room = await hostRoom({
  appId: 'my-game',
  // The public meeting places. See "Where to meet".
  signaller: signallerFor(),
  onPeer: (peer) => {
    const transport = new Transport(peer);

    transport.answer('hello', ({ name }) => ({ welcome: name }));
  },
});

showToPlayer(roomLink(location.href, { secret: room.secret, host: room.host }));

// Whoever opens the link
const { secret, host: hostId, version } = readRoomLink(location.href)!,
  host = new Transport(
    await joinRoom({
      appId: 'my-game',
      secret,
      host: hostId,
      version,
      signaller: signallerFor(),
    })
  );

await host.request('hello', { name: 'Kit' }); // { welcome: 'Kit' }
```

## How it works

- **The link** carries a random secret in its fragment, which is never sent to the page's server. A topic to meet
  under and an encryption key are derived from it with HKDF.
- **A signaller** carries one message each way so the two browsers can connect. It meets the other side at public
  services that anyone may use, of more than one kind, so that a kind being down or filtered out doesn't stop a room
  being found (see [Where to meet](#where-to-meet)). Anything with `listen` and `offer` can stand in.
- **Offers and answers are sealed** with the link's key before a signaller sees them, so it can't read them or swap
  the keys in them, and needn't be trusted.
- **The host signs its answers** with a key of its own, which the link names. Everyone the link was given to has the
  room's key, so without this any of them could answer a newcomer in the host's place.
- **The connection** is direct, using the STUN servers in `rtcConfiguration` (two public ones unless you give your
  own, and TURN servers go in the same place).
- **A peer is a `MessagePipe`:** whole messages, in order. Messages are framed to 16 KiB and held back while the
  channel is full, and a peer that sends one larger than 16 MiB is cut off.
- **`Transport`**, from `link-room/transport`, adds named channels and requests with replies over any pipe, including `createPipePair()`'s
  in-memory one, which is how a host treats its own player like any other.

## How a peer is doing

Each end asks the other "are you there?" every couple of seconds, and a peer says how it stands:

```ts
peer.state; // 'connected', 'unsteady' or 'closed'
peer.onState((state) => showToPlayer(state));

peer.latency; // how long the other end takes to answer, in ms, smoothed: null until it has
peer.buffered; // bytes waiting to be sent

await peer.quality(); // { state, latency, buffered, route: 'direct' | 'relay' | null }
```

- **`unsteady`** means nothing has arrived for `unsteadyAfter`, or the browser says the connection is interrupted.
  Nothing is lost yet: what is sent waits, and a peer that is heard from again is `connected` again.
- **`closed`** is for good: when the connection fails or is closed, or after `lostAfter` of silence from a peer
  that is being asked. `onClose` is called as before.
- **`latency`** counts the time a question waits behind what is already being sent, so it rises during a large
  message on a slow connection. With `buffered` it is the nearest thing there is to a measure of bandwidth: a
  connection that can't keep up shows as a backlog that doesn't shrink.
- **A page in the background** has its timers held back by the browser, and a machine that sleeps stops altogether.
  The time a page wasn't running isn't held against the other end, so a page doesn't take everybody for gone when
  it wakes. Whether the others took it for gone is up to how long it was away: one that answered nothing for
  `lostAfter` has been closed by them.
- **A peer on 0.1** is asked nothing, as it wouldn't understand the question: it is `unsteady` only when the
  browser says so, and its `latency` stays `null`.

## Coming back

A connection that has closed is not mended. The joiner joins again and gets a new peer, and nothing that was sent on
the old one is sent again: say what state the game is in when a member comes back, as for a new one.

To have the host know who has come back, join with an identity and keep it:

```ts
import {
  createMemberIdentity,
  exportMemberIdentity,
  importMemberIdentity,
} from 'link-room';

const kept = localStorage.getItem('me'),
  identity = kept
    ? await importMemberIdentity(JSON.parse(kept))
    : await createMemberIdentity();

localStorage.setItem(
  'me',
  JSON.stringify(await exportMemberIdentity(identity))
);

const host = await joinRoom({
  appId,
  secret,
  host: hostId,
  version,
  signaller,
  identity,
});
```

The host's `peer.member` is then the same string each time that joiner connects (`null` for one that gave no
identity). A member that joins while its last connection is still in the room takes that connection's place: the old
peer is closed first, then `onPeer` is called with the new one, and a full room lets it in. Nobody else can join as
that member: each offer is signed with the member's key, for that one connection and that one host, and an
offer that has been taken up once is not answered again.

An identity is one member at a time. Two tabs that share one, as two tabs of a browser share `localStorage`, each
take the other's place when they join, over and over if both join again by themselves. Keep it in `sessionStorage`
unless you want one player to a browser.

Pass the link's `version` on to `joinRoom`. A link made by this release says so, and a joiner that is told won't
accept an answer made as 0.1 made them, which is how somebody between the two could otherwise have a member let in
as nobody. A link from a 0.1 host says nothing, and its joiners are let in as 0.1 let them in.

## Options

| Option             | On                     | Default            |                                                                    |
| ------------------ | ---------------------- | ------------------ | ------------------------------------------------------------------ |
| `appId`            | both                   | required           | Keeps your rooms apart from other applications' on one rendezvous  |
| `signaller`        | both                   | required           | Where to meet: `signallerFor()` for the public meeting places      |
| `onStatus`         | both                   |                    | Told how the meeting places stand, at the start and at each change |
| `rtcConfiguration` | both                   | public STUN        | Passed to `RTCPeerConnection`: `iceServers` for STUN and TURN      |
| `codec`            | both                   | JSON               | How a message becomes bytes                                        |
| `gatherTimeout`    | both                   | 4000 ms            | How long to wait for ICE candidates before sending what there is   |
| `connectTimeout`   | both                   | 30 000 ms          | How long a connection may take once answered                       |
| `secret`           | `hostRoom`, `joinRoom` | a new one, to host | The room                                                           |
| `host`             | `joinRoom`             | required           | The id of the host's key, from the link                            |
| `identity`         | `hostRoom`             | a new one          | The host's signing key: keep it for old links to go on working     |
| `maxPeers`         | `hostRoom`             | no limit           | Later joiners get `RoomRefused`                                    |
| `heartbeat`        | both                   | 2000 ms            | How often the other end is asked if it is there: 0 for never       |
| `unsteadyAfter`    | both                   | 6000 ms            | How long with nothing heard before a peer is `unsteady`            |
| `lostAfter`        | both                   | 30 000 ms          | How long with nothing heard before a peer is closed                |
| `identity`         | `joinRoom`             |                    | The member's key, to be known by when it comes back                |
| `version`          | `joinRoom`             | 1                  | What the link says of its host: pass `readRoomLink`'s on           |
| `holdTimeout`      | `hostRoom`             | 10 000 ms          | How long a connection still being made keeps its place when full   |
| `timeout`          | `joinRoom`             | 60 000 ms          | How long to look for the host before `RoomNotFound`                |
| `signal`           | `joinRoom`             |                    | An `AbortSignal` to give up with                                   |

`joinRoom` rejects with `RoomNotFound` (nobody answered), `ConnectionFailed` (the host answered, and the two networks
wouldn't connect: some won't without a TURN server) or `RoomRefused`.

## Where to meet

The host and a joiner need one meeting place in common, and a room uses several at once. Each is one line of text,
so a list of them can be kept in a setting or put in a link:

| Address                          | Kind                                                              | Class                       |
| -------------------------------- | ----------------------------------------------------------------- | --------------------------- |
| `wss://tracker.example`          | A WebTorrent WebSocket tracker (`npx bittorrent-tracker --ws`)    | `TrackerSignaller`          |
| `nostr+wss://relay.example`      | A [Nostr](https://github.com/nostr-protocol/nips) relay           | `NostrSignaller`            |
| `mqtt+wss://broker.example/mqtt` | An MQTT broker, over WebSockets                                   | `MqttSignaller`             |
| `local`                          | Other pages of the same origin in the same browser, for trying it | `BroadcastChannelSignaller` |

```ts
import { publicMqttBrokers, signallerFor } from 'link-room';

// The default: public trackers and public Nostr relays.
signallerFor();

// Your own choice, of any kinds.
signallerFor([
  'wss://tracker.example',
  'nostr+wss://relay.example',
  ...publicMqttBrokers.map((url) => `mqtt+${url}`),
]);
```

`publicRendezvous` is `publicTrackers` and `publicNostrRelays`. Nobody promises any of them stays up, which is why
there are several, and each passed an offer and its answer when the list was made. `publicMqttBrokers` are brokers
their owners open to anyone for testing: they work, and they aren't among the defaults because that is all their
owners offer them for.

A meeting place that can't be reached is an `onWarning` and no more, and it is tried again with a growing wait.
`onStatus` says how they all stand, as `{ reachable, failing, total, places }`, when a room starts to listen or a joiner to
look, and at each change, so its first call comes before `hostRoom` has resolved. With `failing` equal to `total`,
nobody new can find the room. Whoever is already in it
stays connected, as a meeting place is only used to get connected. `places` has each one's address and whether it
is `trying`, `reachable` or `failing`.

`signallerFor()` brings in every kind. A page that wants one kind only can make that signaller itself, and a bundler
then leaves the others out.

None of them is trusted with anything. They see a topic derived from the link's secret and messages sealed with its
key, and the addresses of whoever connects to them.

## What it doesn't do

- **Get through every NAT.** With STUN alone some pairs of networks can't connect. Give it a TURN server if you have
  one.
- **Stop the host cheating.** The host's page holds whatever it holds.
- **Keep out anyone who has the link.** The link is the invitation: whoever has it can join, until the room is full
  or stops listening. They can also keep others out of a room with a limit, by taking its places or by asking for
  them without end, and can see the addresses of those who join later. A room that has to shut somebody out needs a
  new link.
- **Mend a connection.** A peer that has gone is told to you (see [How a peer is doing](#how-a-peer-is-doing)), and
  getting back in is joining again (see [Coming back](#coming-back)).
- **Measure bandwidth.** It says how long the other end takes to answer and how much is waiting to be sent, and no
  more.
- **Connect joiners to each other.** It is a star, with the host in the middle.

The reasoning, with its sources, is written up for [civ.one](https://civ.one), the game it was made for, in
[civ-clone/web-renderer#1755](https://github.com/civ-clone/web-renderer/pull/1755).

## Working on it

```bash
npm install
npm run typecheck
npm test
```

The tests need Node 24 or later, which runs the TypeScript as it is. They run a tracker, a relay and a broker of
their own, and never reach a public one. `npm run build` writes the JavaScript that is published to `dist`.

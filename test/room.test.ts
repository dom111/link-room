import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  BroadcastChannelSignaller,
  CombinedSignaller,
  ConnectionFailed,
  RoomNotFound,
  RoomRefused,
  createHostIdentity,
  createMemberIdentity,
  exportMemberIdentity,
  importMemberIdentity,
  memberIdOf,
  createRoomSecret,
  deriveRoomKeys,
  hostIdOf,
  hostRoom,
  joinRoom,
  seal,
  sign,
  unseal,
  verify,
} from '../src/index.ts';
import type { Peer } from '../src/index.ts';

// Rooms without a browser: a stand-in for `RTCPeerConnection` whose "description" is a name, and which connects to
// the stand-in whose name it was given as its remote description. What is tried here is who a joiner will believe,
// and what is left behind when things stop half way, neither of which needs a real connection.

const connections: Map<string, FakeConnection> = new Map();

let made = 0;

class FakeChannel extends EventTarget {
  binaryType = 'blob';
  readyState = 'connecting';
  bufferedAmount = 0;
  bufferedAmountLowThreshold = 0;
  other: FakeChannel | null = null;
  // Whether what is sent goes nowhere, as from a machine that has gone without saying so.
  static silent = false;
  sent = 0;

  send(data: ArrayBuffer): void {
    const other = this.other!;

    this.sent++;

    if (FakeChannel.silent) {
      return;
    }

    queueMicrotask(() =>
      other.dispatchEvent(Object.assign(new Event('message'), { data }))
    );
  }

  close(): void {
    if (this.readyState === 'closed') {
      return;
    }

    this.readyState = 'closed';
    this.dispatchEvent(new Event('close'));
    this.other?.close();
  }

  open(other: FakeChannel): void {
    this.other = other;
    this.readyState = 'open';
    this.dispatchEvent(new Event('open'));
  }
}

class FakeConnection extends EventTarget {
  static connects = true;

  name = `connection-${++made}`;
  iceGatheringState = 'complete';
  connectionState = 'new';
  localDescription: { sdp: string } | null = null;
  remote: string | null = null;
  channel = new FakeChannel();

  constructor() {
    super();

    connections.set(this.name, this);
  }

  createDataChannel(): FakeChannel {
    return this.channel;
  }

  async createOffer(): Promise<{ type: string; sdp: string }> {
    return { type: 'offer', sdp: this.name };
  }

  async createAnswer(): Promise<{ type: string; sdp: string }> {
    return { type: 'answer', sdp: this.name };
  }

  async setLocalDescription({ sdp }: { sdp: string }): Promise<void> {
    this.localDescription = { sdp };
  }

  async setRemoteDescription({
    type,
    sdp,
  }: {
    type: string;
    sdp: string;
  }): Promise<void> {
    this.remote = sdp;

    const other = connections.get(sdp);

    // The side that takes the answer is the last to know, so that is when the two are joined.
    if (
      type === 'answer' &&
      FakeConnection.connects &&
      other?.remote === this.name
    ) {
      this.connectionState = other.connectionState = 'connected';
      this.channel.open(other.channel);
      other.channel.open(this.channel);
    }
  }

  close(): void {
    if (this.connectionState === 'closed') {
      return;
    }

    this.connectionState = 'closed';
    this.channel.close();
  }
}

const RTCPeerConnection =
    FakeConnection as unknown as typeof globalThis.RTCPeerConnection,
  options = (appId = 'test') => ({
    appId,
    signaller: new BroadcastChannelSignaller({ retry: 20 }),
    RTCPeerConnection,
  }),
  tick = (time = 30): Promise<void> =>
    new Promise((resolve) => setTimeout(resolve, time)),
  open = (): number =>
    [...connections.values()].filter(
      ({ connectionState }) => connectionState !== 'closed'
    ).length;

test('a joiner and a host are connected, and what one sends the other receives', async () => {
  const peers: Peer[] = [],
    room = await hostRoom({ ...options(), onPeer: (peer) => peers.push(peer) }),
    host = await joinRoom({
      ...options(),
      secret: room.secret,
      host: room.host,
    }),
    heard: unknown[] = [];

  await tick();

  assert.equal(peers.length, 1);
  assert.equal(room.peers.size, 1);

  peers[0].onMessage((message) => heard.push(message));
  host.send({ hello: 'host' });
  await tick();

  assert.deepEqual(heard, [{ hello: 'host' }]);

  // A peer that goes is no longer in the room, and its connection is closed at both ends.
  host.close();
  await tick();

  assert.equal(room.peers.size, 0);
  assert.equal(open(), 0);

  room.close();
});

test('another holder of the link who answers first is not believed, whatever it answers with', async () => {
  const peers: Peer[] = [],
    room = await hostRoom({ ...options(), onPeer: (peer) => peers.push(peer) }),
    { topic, key } = await deriveRoomKeys('test', room.secret),
    impostor = await createHostIdentity(),
    evil = new FakeConnection(),
    seen: string[] = [];

  // A guest who kept the link: it has the room's key, so it can read every offer and seal an answer, and it answers
  //  at once, ahead of the host, three ways: as itself, refusing, and signed with a key of its own.
  const listening = new BroadcastChannelSignaller().listen(
    topic,
    async (text) => {
      const offer = (await unseal(key, 'offer', text)) as {
        id: string;
        sdp: string;
      };

      seen.push(offer.id);

      return seal(
        key,
        'answer',
        [
          { v: 1, id: offer.id, sdp: evil.name },
          { v: 1, id: offer.id, refused: 'full' },
          {
            v: 1,
            id: offer.id,
            sdp: evil.name,
            ...(await sign(impostor, [offer.id, offer.sdp, evil.name, null])),
          },
        ][seen.length % 3]
      );
    }
  );

  for (let join = 0; join < 3; join++) {
    const host = await joinRoom({
      ...options(),
      secret: room.secret,
      host: room.host,
    });

    assert.equal(
      (host.connection as unknown as FakeConnection).remote !== evil.name,
      true
    );

    host.close();
  }

  // All three kinds of answer were given, and each join still ended at the host.
  assert.ok(seen.length >= 3);
  assert.equal(peers.length, 3);

  listening.close();
  evil.close();
  room.close();
});

test('nobody hosting, a full room and two networks that will not connect each say which', async () => {
  await assert.rejects(
    joinRoom({
      ...options(),
      secret: createRoomSecret(),
      host: 'nobody',
      timeout: 150,
      offerLifetime: 60,
    }),
    RoomNotFound
  );

  const room = await hostRoom({
      ...options(),
      maxPeers: 1,
      holdTimeout: 250,
      onPeer: () => {},
    }),
    first = await joinRoom({
      ...options(),
      secret: room.secret,
      host: room.host,
    });

  await assert.rejects(
    joinRoom({ ...options(), secret: room.secret, host: room.host }),
    RoomRefused
  );

  // A place that empties can be taken again.
  first.close();
  await tick();

  // One held only by a connection that never opened is kept for a while, and then given to whoever comes next.
  FakeConnection.connects = false;

  await assert.rejects(
    joinRoom({
      ...options(),
      secret: room.secret,
      host: room.host,
      connectTimeout: 60,
    }),
    ConnectionFailed
  );

  FakeConnection.connects = true;

  await assert.rejects(
    joinRoom({ ...options(), secret: room.secret, host: room.host }),
    RoomRefused
  );
  await tick(250);

  const second = await joinRoom({
    ...options(),
    secret: room.secret,
    host: room.host,
  });

  second.close();
  await tick();

  FakeConnection.connects = false;

  await assert.rejects(
    joinRoom({
      ...options(),
      secret: room.secret,
      host: room.host,
      connectTimeout: 80,
    }),
    ConnectionFailed
  );

  FakeConnection.connects = true;
  room.close();

  // The wrong application's room is nobody's.
  await assert.rejects(
    joinRoom({
      ...options('other'),
      secret: room.secret,
      host: room.host,
      timeout: 100,
    }),
    RoomNotFound
  );

  assert.equal(open(), 0);
});

test('a room closed, or a join given up, while a connection is being made leaves nothing behind', async () => {
  const peers: Peer[] = [];

  FakeConnection.connects = false;

  const room = await hostRoom({
      ...options(),
      onPeer: (peer) => peers.push(peer),
    }),
    stop = new AbortController(),
    joining = joinRoom({
      ...options(),
      secret: room.secret,
      host: room.host,
      signal: stop.signal,
    });

  // Answered, and now waiting for a connection that isn't coming.
  await tick(100);
  assert.equal(open(), 2);

  stop.abort(new Error('Given up.'));

  await assert.rejects(joining, /Given up/);

  room.close();
  await tick();

  assert.equal(open(), 0);
  assert.equal(peers.length, 0);

  FakeConnection.connects = true;

  // And one given up before it began makes no connection at all.
  const before = made;

  await assert.rejects(
    joinRoom({
      ...options(),
      secret: room.secret,
      host: room.host,
      signal: stop.signal,
    }),
    /Given up/
  );

  assert.equal(made, before);
});

test('a flood of offers costs the room a bounded amount, and a joiner part-way in keeps its place', async () => {
  const warnings: string[] = [],
    peers: Peer[] = [],
    room = await hostRoom({
      ...options(),
      onPeer: (peer) => peers.push(peer),
      onWarning: (error) => warnings.push(error.message),
    }),
    { topic, key } = await deriveRoomKeys('test', room.secret),
    flood = new BroadcastChannel(
      `link-room:${Array.from(topic, (byte) => byte.toString(16).padStart(2, '0')).join('')}`
    );

  FakeConnection.connects = false;

  for (let offer = 0; offer < 300; offer++) {
    flood.postMessage({
      kind: 'offer',
      from: 'flood',
      offer: await seal(key, 'offer', {
        v: 1,
        id: `flood-${offer}`,
        sdp: 'nowhere',
      }),
    });
  }

  await tick(200);

  FakeConnection.connects = true;

  const host = await joinRoom({
    ...options(),
    secret: room.secret,
    host: room.host,
  });

  await tick();

  assert.equal(peers.length, 1);
  assert.equal(
    warnings.filter((warning) => warning.includes('more offers')).length,
    1
  );

  host.close();
  room.close();
  await tick();

  // In a room with one place, offers that arrive while a joiner is connecting don't take the place from it.
  const small = await hostRoom({
      ...options('small'),
      maxPeers: 1,
      onPeer: () => {},
    }),
    keys = await deriveRoomKeys('small', small.secret),
    crowd = new BroadcastChannel(
      `link-room:${Array.from(keys.topic, (byte) => byte.toString(16).padStart(2, '0')).join('')}`
    ),
    offers = await Promise.all(
      Array.from({ length: 20 }, (_, offer) =>
        seal(keys.key, 'offer', { v: 1, id: `crowd-${offer}`, sdp: 'nowhere' })
      )
    );

  let crowded = false;

  // The crowd's offers go out the moment the joiner's is heard, so they reach the host while it is answering.
  crowd.onmessage = ({ data }): void => {
    if (data?.kind !== 'offer' || crowded) {
      return;
    }

    crowded = true;
    offers.forEach((offer) =>
      crowd.postMessage({ kind: 'offer', from: 'crowd', offer })
    );
  };

  const joining = joinRoom({
    ...options('small'),
    secret: small.secret,
    host: small.host,
  });

  (await joining).close();
  assert.ok(crowded);

  crowd.close();
  flood.close();
  small.close();
  await tick();

  assert.equal(open(), 0);
});

test('a failed join says when both ends gave the same public address', () => {
  const failed = (mine: string, theirs: string): ConnectionFailed =>
    new ConnectionFailed('no', [
      `mine: ${mine}`,
      `theirs: ${theirs}`,
      'host a to host b: in-progress',
    ]);

  assert.ok(
    failed(
      '192.168.1.2 5000 typ host; 203.0.113.7 5000 typ srflx',
      'x.local 6000 typ host; 203.0.113.7 6000 typ srflx'
    ).sameNetwork
  );
  assert.ok(
    !failed(
      '192.168.1.2 5000 typ host; 203.0.113.7 5000 typ srflx',
      '198.51.100.9 6000 typ srflx'
    ).sameNetwork
  );
  // The same local address behind two different routers says nothing.
  assert.ok(
    !failed('192.168.1.2 5000 typ host', '192.168.1.2 6000 typ host')
      .sameNetwork
  );
  assert.ok(!new ConnectionFailed('no').sameNetwork);
});

test('an offer that arrives by two routes makes one connection, and the room says how many routes it has', async () => {
  const peers: Peer[] = [],
    counts: string[] = [],
    two = () =>
      new CombinedSignaller([
        new BroadcastChannelSignaller({ retry: 20 }),
        new BroadcastChannelSignaller({ retry: 20 }),
      ]),
    room = await hostRoom({
      ...options('two-routes'),
      signaller: two(),
      onPeer: (peer) => peers.push(peer),
      onStatus: ({ reachable, total }) => counts.push(`${reachable}/${total}`),
    }),
    before = made,
    host = await joinRoom({
      ...options('two-routes'),
      signaller: two(),
      secret: room.secret,
      host: room.host,
    });

  await tick(100);

  assert.equal(peers.length, 1);
  assert.equal(room.peers.size, 1);
  // One connection at each end, though the host was handed the offer four times over and more.
  assert.equal(made - before, 2);
  assert.equal(counts.at(-1), '2/2');

  host.close();
  room.close();
});

const hexOf = (bytes: Uint8Array): string =>
    Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join(''),
  // An offer put to a room by hand, and what the room said back, unsealed.
  //  `null` when it said nothing in the time given.
  put = async (
    appId: string,
    secret: string,
    offer: object,
    wait?: number
  ): Promise<any> => {
    const { topic, key } = await deriveRoomKeys(appId, secret),
      channel = new BroadcastChannel(`link-room:${hexOf(topic)}`),
      answer = new Promise<string | null>((resolve) => {
        if (wait !== undefined) {
          setTimeout(() => resolve(null), wait);
        }

        channel.onmessage = ({ data }): void => {
          if (data?.kind === 'answer' && data.to === 'by-hand') {
            resolve(data.answer);
          }
        };
      });

    channel.postMessage({
      kind: 'offer',
      from: 'by-hand',
      offer: await seal(key, 'offer', offer),
    });

    const said = await answer,
      unsealed = said === null ? null : await unseal(key, 'answer', said);

    channel.close();

    return unsealed;
  },
  quick = { heartbeat: 20, unsteadyAfter: 80, lostAfter: 400 };

test('each end knows how long the other takes to answer, and when it has gone quiet, come back, and gone for good', async () => {
  const peers: Peer[] = [],
    room = await hostRoom({
      ...options('health'),
      ...quick,
      onPeer: (peer) => peers.push(peer),
    }),
    host = await joinRoom({
      ...options('health'),
      ...quick,
      secret: room.secret,
      host: room.host,
    }),
    states: string[] = [];

  await tick(120);

  const [guest] = peers;

  host.onState((state) => states.push(`host ${state}`));
  guest.onState((state) => states.push(`guest ${state}`));

  assert.equal(host.state, 'connected');
  assert.equal(guest.state, 'connected');
  assert.equal(typeof host.latency, 'number');
  assert.equal(typeof guest.latency, 'number');
  assert.deepEqual(await host.quality(), {
    state: 'connected',
    latency: host.latency,
    buffered: 0,
    // The stand-in connection has nothing to say about its route.
    route: null,
  });

  // Nothing gets through either way, and nothing says so.
  FakeChannel.silent = true;
  await tick(200);

  assert.deepEqual(states.sort(), ['guest unsteady', 'host unsteady']);
  assert.equal(room.peers.size, 1);

  FakeChannel.silent = false;
  await tick(100);

  assert.equal(host.state, 'connected');
  assert.equal(guest.state, 'connected');

  FakeChannel.silent = true;
  await tick(700);
  FakeChannel.silent = false;

  assert.equal(host.state, 'closed');
  assert.equal(guest.state, 'closed');
  assert.ok(host.closed);
  assert.equal(room.peers.size, 0);
  assert.equal(states.at(-1)!.split(' ')[1], 'closed');

  room.close();
});

test('nothing is asked of a peer when asking is turned off, and a quiet one is not taken for gone', async () => {
  const peers: Peer[] = [],
    off = { heartbeat: 0, unsteadyAfter: 30, lostAfter: 60 },
    room = await hostRoom({
      ...options('no-heartbeat'),
      ...off,
      onPeer: (peer) => peers.push(peer),
    }),
    host = await joinRoom({
      ...options('no-heartbeat'),
      ...off,
      secret: room.secret,
      host: room.host,
    });

  await tick(200);

  assert.equal(host.state, 'connected');
  assert.equal(peers[0].state, 'connected');
  assert.equal(host.latency, null);

  host.close();
  room.close();
});

test('a member that comes back takes its own place, in a full room too, and nobody else can', async () => {
  const peers: Peer[] = [],
    closed: string[] = [],
    identity = await createMemberIdentity(),
    // Kept as a page would keep it, and read back.
    kept = await importMemberIdentity(
      JSON.parse(JSON.stringify(await exportMemberIdentity(identity)))
    ),
    member = await memberIdOf(identity),
    room = await hostRoom({
      ...options('members'),
      maxPeers: 1,
      onPeer: (peer) => {
        peers.push(peer);
        peer.onClose(() => closed.push(peer.id));
      },
    }),
    joining = { ...options('members'), secret: room.secret, host: room.host },
    first = await joinRoom({ ...joining, identity });

  await tick();

  assert.equal(first.member, member);
  assert.equal(peers[0].member, member);

  // A stranger, and another member, are told the room is full.
  await assert.rejects(joinRoom(joining), RoomRefused);
  await assert.rejects(
    joinRoom({ ...joining, identity: await createMemberIdentity() }),
    RoomRefused
  );
  assert.equal(room.peers.size, 1);

  // The member's first connection is still there as far as the host knows, and it gets in all the same.
  const second = await joinRoom({ ...joining, identity: kept });

  await tick();

  assert.equal(peers.length, 2);
  assert.equal(peers[1].member, member);
  assert.notEqual(peers[1].id, peers[0].id);
  // The old one was closed before the new one was handed over, at both ends.
  assert.deepEqual(closed, [peers[0].id]);
  assert.ok(first.closed);
  assert.ok(!second.closed);
  assert.deepEqual([...room.peers], [peers[1]]);

  const heard: unknown[] = [];

  peers[1].onMessage((message) => heard.push(message));
  second.send('back');
  await tick();

  assert.deepEqual(heard, ['back']);

  second.close();
  room.close();
});

test('an offer signed as a member by somebody else, or for another connection, is refused', async () => {
  const peers: Peer[] = [],
    room = await hostRoom({
      ...options('forged'),
      onPeer: (peer) => peers.push(peer),
    }),
    member = await createMemberIdentity(),
    answer = await put('forged', room.secret, {
      v: 1,
      id: 'forged',
      sdp: 'nowhere',
      features: ['control'],
      // A real signature by the member, of another connection's offer.
      member: await sign(member, [
        'link-room member',
        room.host,
        'theirs',
        'elsewhere',
      ]),
    }),
    passed = await put('forged', room.secret, {
      v: 1,
      id: 'passed-on',
      sdp: 'nowhere',
      features: ['control'],
      // And one of this very offer, made for the host of another room and passed on by that host.
      member: await sign(member, [
        'link-room member',
        await hostIdOf(await createHostIdentity()),
        'passed-on',
        'nowhere',
      ]),
    });

  assert.equal(answer.refused, 'identity');
  assert.equal(answer.sdp, undefined);
  assert.equal(passed.refused, 'identity');
  assert.equal(peers.length, 0);

  room.close();
});

test("a member's offer sent again once its answer is forgotten is not taken for a new one", async () => {
  const room = await hostRoom({
      ...options('stale'),
      maxPeers: 2,
      onPeer: () => {},
    }),
    first = await joinRoom({
      ...options('stale'),
      secret: room.secret,
      host: room.host,
    }),
    identity = await createMemberIdentity(),
    mine = new FakeConnection();

  mine.localDescription = { sdp: mine.name };

  const offer = {
      v: 1,
      id: 'again',
      sdp: mine.name,
      features: ['control'],
      member: await sign(identity, [
        'link-room member',
        room.host,
        'again',
        mine.name,
      ]),
    },
    answer = await put('stale', room.secret, offer);

  await mine.setRemoteDescription({ type: 'answer', sdp: answer.sdp });
  await tick();

  assert.equal(room.peers.size, 2);

  // Enough other offers that the room no longer remembers what it said to that one.
  for (let other = 0; other < 260; other++) {
    await put('stale', room.secret, { v: 1, id: `other-${other}`, sdp: 'x' });
  }

  // It says nothing to it, and nothing to it with something the member didn't sign changed, which is the way to
  //  get it past what the room remembers without waiting.
  assert.equal(await put('stale', room.secret, offer, 100), null);
  assert.equal(
    await put('stale', room.secret, { ...offer, features: [] }, 100),
    null
  );
  assert.equal(room.peers.size, 2);

  // Somebody else's offer under the same id is not that offer.
  assert.equal(
    (
      await put('stale', room.secret, {
        ...offer,
        sdp: 'elsewhere',
        member: await sign(await createMemberIdentity(), [
          'link-room member',
          room.host,
          'again',
          'elsewhere',
        ]),
      })
    ).refused,
    'full'
  );

  first.close();
  room.close();
});

test('a page from the first release and one from this one still connect, each as the other expects', async () => {
  // An offer as the first release makes one: no features. The answer is signed as that release checks it, and
  //  says nothing of features.
  const peers: Peer[] = [],
    room = await hostRoom({
      ...options('old-joiner'),
      ...quick,
      onPeer: (peer) => peers.push(peer),
    }),
    old = new FakeConnection();

  old.localDescription = { sdp: old.name };

  const answer = await put('old-joiner', room.secret, {
    v: 1,
    id: 'old',
    sdp: old.name,
  });

  assert.equal(answer.features, undefined);
  assert.ok(
    await verify(room.host, answer, ['old', old.name, answer.sdp, null])
  );

  await old.setRemoteDescription({ type: 'answer', sdp: answer.sdp });
  await tick(150);

  // It is in the room, and was sent nothing it wouldn't understand: no question was put to it.
  assert.equal(peers.length, 1);
  assert.equal(peers[0].state, 'connected');
  assert.equal(peers[0].latency, null);
  assert.equal(connections.get(answer.sdp)!.channel.sent, 0);

  room.close();

  // A host as the first release is one: it signs four things, and says nothing of features.
  const secret = createRoomSecret(),
    identity = await createHostIdentity(),
    { topic, key } = await deriveRoomKeys('old-host', secret),
    hosts: FakeConnection[] = [],
    signaller = new BroadcastChannelSignaller({ retry: 20 }),
    session = signaller.listen(topic, async (text) => {
      const offer = (await unseal(key, 'offer', text)) as any,
        connection = new FakeConnection();

      hosts.push(connection);
      await connection.setRemoteDescription({ type: 'offer', sdp: offer.sdp });

      return seal(key, 'answer', {
        v: 1,
        id: offer.id,
        sdp: connection.name,
        ...(await sign(identity, [offer.id, offer.sdp, connection.name, null])),
      });
    }),
    host = await joinRoom({
      ...options('old-host'),
      ...quick,
      secret,
      host: await hostIdOf(identity),
    });

  await tick(150);

  assert.equal(host.state, 'connected');
  assert.equal(host.latency, null);
  assert.equal((host.connection as unknown as FakeConnection).channel.sent, 0);

  host.close();

  // A joiner whose link says the host is of this release takes no such answer: somebody between the two could
  //  otherwise have the host answer that way, by taking out of the offer what it says it knows.
  await assert.rejects(
    joinRoom({
      ...options('old-host'),
      secret,
      host: await hostIdOf(identity),
      version: 2,
      timeout: 300,
    }),
    RoomNotFound
  );
  session.close();
});

test('an offer with what it knows taken out, sent first, does not have its answer given to the real one', async () => {
  const room = await hostRoom({ ...options('stripped'), onPeer: () => {} }),
    identity = await createMemberIdentity(),
    real = {
      v: 1,
      id: 'mine',
      sdp: 'somewhere',
      features: ['control'],
      member: await sign(identity, [
        'link-room member',
        room.host,
        'mine',
        'somewhere',
      ]),
    },
    stripped = await put('stripped', room.secret, {
      v: 1,
      id: 'mine',
      sdp: 'somewhere',
    }),
    answer = await put('stripped', room.secret, real);

  assert.equal(stripped.features, undefined);
  assert.deepEqual(answer.features, ['control']);
  assert.ok(
    await verify(room.host, answer, [
      'mine',
      'somewhere',
      answer.sdp,
      null,
      real.features,
      real.member,
      ['control'],
    ])
  );

  // And what an offer says it knows is looked at before it is believed.
  const warnings: Error[] = [],
    careful = await hostRoom({
      ...options('careful'),
      onPeer: () => {},
      onWarning: (warning) => warnings.push(warning),
    });

  const { topic, key } = await deriveRoomKeys('careful', careful.secret),
    channel = new BroadcastChannel(`link-room:${hexOf(topic)}`);

  channel.postMessage({
    kind: 'offer',
    from: 'by-hand',
    offer: await seal(key, 'offer', { v: 1, id: 'odd', sdp: 'x', features: 5 }),
  });
  await tick(50);
  channel.close();

  assert.deepEqual(warnings, []);

  room.close();
  careful.close();
});

test('members who all come back at once to a full room are all let in', async () => {
  const peers: Peer[] = [],
    room = await hostRoom({
      ...options('together'),
      maxPeers: 3,
      onPeer: (peer) => peers.push(peer),
    }),
    joining = { ...options('together'), secret: room.secret, host: room.host },
    identities = await Promise.all([0, 1, 2].map(() => createMemberIdentity()));

  for (const identity of identities) {
    await joinRoom({ ...joining, identity });
  }

  await tick();

  assert.equal(room.peers.size, 3);

  // The host still has all three, and each asks again before any of the others is through.
  const back = await Promise.all(
    identities.map((identity) => joinRoom({ ...joining, identity }))
  );

  await tick();

  assert.equal(room.peers.size, 3);
  assert.equal(peers.length, 6);
  assert.ok(back.every((peer) => !peer.closed));
  assert.deepEqual(
    [...room.peers].map(({ member }) => member).sort(),
    (await Promise.all(identities.map(memberIdOf))).sort()
  );

  back.forEach((peer) => peer.close());
  room.close();
});

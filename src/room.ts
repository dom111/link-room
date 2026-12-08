import type { Codec, Disposer, MessagePipe } from './pipe.ts';
import { Listeners } from './pipe.ts';
import { FramedPipe } from './framing.ts';
import {
  createHostIdentity,
  createRoomSecret,
  deriveRoomKeys,
  hostIdOf,
  memberIdOf,
  seal,
  sign,
  signerOf,
  unseal,
  verify,
} from './link.ts';
import type { HostIdentity, MemberIdentity, Signed } from './link.ts';
import type { Signaller, SignallerStatus } from './signalling/Signaller.ts';

// A room: one host, and the peers that have joined it, each on a data channel of its own to the host (a star).
//
// Joining goes: the joiner makes an offer, seals it with the room's key and gives it to the signaller; the host
// unseals it, answers, and seals the answer back. Each side waits for its ICE candidates to be gathered before it
// sends, so the whole description crosses in one message each way and a signaller has only to carry two strings
// (regular ICE, not trickle ICE, which RFC 8838 adds).
//
// The seal is what makes the connection safe from the signaller. A WebRTC connection is as trustworthy as the
// fingerprints in the descriptions that set it up (RFC 8827 §4.1), and whoever carries those could swap them (§9.1). Sealed
// with a key only the link's holders have, they arrive as sent or not at all.
//
// That key is every link-holder's, though, so it can't tell the host from another guest. The host signs each answer
// with a key of its own, which the link names, and a joiner takes no other answer (`link.ts`).

/** The STUN servers used when none are given: public ones, with no promise that they stay up. */
export const defaultRtcConfiguration: RTCConfiguration = {
  iceServers: [
    { urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] },
  ],
};

export type RoomOptions = {
  /** Keeps this application's rooms apart from any other's: the same on the host and on those who join. */
  appId: string;
  /** How the two sides find each other: `signallerFor()` for the public meeting places. */
  signaller: Signaller;
  /** Passed to each `RTCPeerConnection`: `iceServers` is where STUN and TURN servers are named. */
  rtcConfiguration?: RTCConfiguration;
  codec?: Codec;
  /** How long to wait for ICE candidates before sending what has been gathered, in milliseconds. */
  gatherTimeout?: number;
  /** How long a connection may take to open once the offer has been answered, in milliseconds. */
  connectTimeout?: number;
  onWarning?: (error: Error) => void;
  /**
   * Called as the room starts to listen or to look, and whenever how the signaller's meeting places stand changes.
   * With all of them failing, nobody new can find the room, though whoever is already connected stays so.
   * The first call comes before `hostRoom` or `joinRoom` has resolved.
   */
  onStatus?: (status: SignallerStatus) => void;
  /**
   * How often each end asks the other whether it is there, in milliseconds, and 0 for never. Asking is what gives
   * `latency`, and notices an end that has gone quiet before the browser does.
   */
  heartbeat?: number;
  /** How long nothing may arrive before a peer is `unsteady`, in milliseconds. */
  unsteadyAfter?: number;
  /** How long nothing may arrive before a peer is given up and closed, in milliseconds. */
  lostAfter?: number;
  /** An `RTCPeerConnection` to use in place of the global one. */
  RTCPeerConnection?: typeof RTCPeerConnection;
};

/**
 * How a peer's connection is doing. `unsteady` is when nothing has been heard for a while, or the browser says the
 * connection has been interrupted: it may come back by itself, and it is `closed` when it doesn't.
 */
export type PeerState = 'connected' | 'unsteady' | 'closed';

export type PeerQuality = {
  state: PeerState;
  /** How long a question takes to come back answered, in milliseconds, smoothed. `null` until one has. */
  latency: number | null;
  /** How much is waiting to be sent, in bytes. One that keeps growing is a connection that can't keep up. */
  buffered: number;
  /** Whether the two ends reach each other directly or through a TURN relay. `null` when the browser won't say. */
  route: 'direct' | 'relay' | null;
};

export interface Peer extends MessagePipe {
  /** One connection's name, made by the peer that joined: not an identity. */
  readonly id: string;
  readonly connection: RTCPeerConnection;
  /**
   * Who is at the other end, from one connection to the next: the id of the key a joiner came with
   * (`joinRoom`'s `identity`), or `null` for one that came with none. On the joining side, its own.
   */
  readonly member: string | null;
  readonly state: PeerState;
  /** Called whenever `state` changes. */
  onState(handler: (state: PeerState) => void): Disposer;
  /** As `PeerQuality` has it. */
  readonly latency: number | null;
  readonly buffered: number;
  quality(): Promise<PeerQuality>;
}

export type HostedRoom = {
  readonly secret: string;
  /** The id of the key this host signs with, for the link (`roomLink`). */
  readonly host: string;
  readonly peers: ReadonlySet<Peer>;
  /** Stops new peers finding the room. Those already in it stay connected. */
  stopListening(): void;
  /** Stops listening and closes every peer. */
  close(): void;
};

/** Nobody answered: the link is wrong, or the host has gone. */
export class RoomNotFound extends Error {
  override name = 'RoomNotFound';
}

/** The host answered, and no connection could be made between the two networks. */
export class ConnectionFailed extends Error {
  override name = 'ConnectionFailed';
  /**
   * What was tried, one line to each pair of addresses: for saying why, to somebody who can read it. It holds both
   * ends' addresses, which each end was sent anyway.
   */
  readonly tried: string[];
  /**
   * Whether both ends gave the same public address, so are probably on one network: some networks won't connect two
   * of their own devices this way, and that wants saying differently.
   */
  readonly sameNetwork: boolean;

  constructor(message: string, tried: string[] = []) {
    super(message);

    this.tried = tried;
    this.sameNetwork = sharesAddress(tried);
  }
}

// Whether the two ends' lines of candidates name one server-reflexive address between them.
const sharesAddress = (tried: string[]): boolean => {
  const reflexive = (name: string): string[] =>
      (tried.find((line) => line.startsWith(`${name}: `)) ?? '')
        .slice(name.length + 2)
        .split('; ')
        .filter((candidate) => candidate.endsWith('typ srflx'))
        .map((candidate) => candidate.split(' ')[0]),
    theirs = new Set(reflexive('theirs'));

  return reflexive('mine').some((address) => theirs.has(address));
};

// Each pair of addresses a connection tried, and how far it got, while the connection is still there to ask.
const tried = async (connection: RTCPeerConnection): Promise<string[]> => {
  try {
    const stats = [...(await connection.getStats()).values()] as any[],
      byId = new Map(stats.map((stat) => [stat.id, stat])),
      end = (candidate: any): string =>
        candidate
          ? `${candidate.candidateType} ${candidate.address ?? 'hidden'}:${candidate.port} ${candidate.protocol}`
          : 'unknown',
      sdp = (description: RTCSessionDescription | null, name: string): string =>
        `${name}: ${
          (description?.sdp.match(/^a=candidate:.*$/gm) ?? [])
            .map((line) => line.split(' ').slice(4, 8).join(' '))
            .join('; ') || 'no candidates'
        }`,
      pairs = stats
        .filter(({ type }) => type === 'candidate-pair')
        .map(
          (pair) =>
            `${end(byId.get(pair.localCandidateId))} to ${end(byId.get(pair.remoteCandidateId))}: ${
              pair.state
            }, ${pair.requestsSent ?? '?'} sent, ${pair.responsesReceived ?? '?'} answered, ${
              pair.requestsReceived ?? '?'
            } received`
        );

    return [
      sdp(connection.localDescription, 'mine'),
      sdp(connection.remoteDescription, 'theirs'),
      ...(pairs.length ? pairs : ['no pair of addresses could be tried']),
    ];
  } catch {
    return [];
  }
};

/** The host answered, and would not let this peer in. */
export class RoomRefused extends Error {
  override name = 'RoomRefused';
  readonly reason: string;

  constructor(reason: string) {
    super(`The room refused the connection: ${reason}.`);

    this.reason = reason;
  }
}

// What both ends may come to use beyond the first release, which an offer names and an answer agrees to. The first
//  release names none, and is spoken to as it expects.
const CONTROL = 'control',
  FEATURES = [CONTROL];

type SealedOffer = {
  v: 1;
  id: string;
  sdp: string;
  features?: string[];
  /** A member's signature of this offer. */
  member?: Signed;
};
type SealedAnswer = {
  v: 1;
  id: string;
  sdp?: string;
  refused?: string;
  features?: string[];
} & Partial<Signed>;

// How long the answer to an offer is remembered: a joiner says its offer again until it is answered, for no longer
//  than an offer is tried for.
const REMEMBERED = 2 * 60_000,
  // How many offers' answers are remembered at once. Past this the oldest is forgotten, so a flood of offers costs the
  //  room a bounded amount and can't shut anyone out.
  ANSWERS = 256,
  // How many members' offers are remembered as used.
  USED = 4096;

const isOffer = (value: unknown): value is SealedOffer =>
    typeof value === 'object' &&
    value !== null &&
    (value as SealedOffer).v === 1 &&
    typeof (value as SealedOffer).id === 'string' &&
    (value as SealedOffer).id.length <= 64 &&
    typeof (value as SealedOffer).sdp === 'string' &&
    ((value as SealedOffer).features === undefined ||
      (Array.isArray((value as SealedOffer).features) &&
        (value as SealedOffer).features!.length <= 16 &&
        (value as SealedOffer).features!.every(
          (feature) => typeof feature === 'string'
        ))),
  isAnswer = (value: unknown): value is SealedAnswer =>
    typeof value === 'object' &&
    value !== null &&
    (value as SealedAnswer).v === 1 &&
    typeof (value as SealedAnswer).id === 'string',
  // What the host signs: the offer it answers, and all of what it answers with. An offer that names features gets
  //  them, who it says it is, and what was agreed signed too; one from the first release gets what that expects.
  signedPart = (
    offer: Pick<SealedOffer, 'id' | 'sdp' | 'features' | 'member'>,
    {
      sdp,
      refused,
      features,
    }: { sdp?: string; refused?: string; features?: string[] }
  ): unknown =>
    Array.isArray(offer.features)
      ? [
          offer.id,
          offer.sdp,
          sdp ?? null,
          refused ?? null,
          offer.features,
          offer.member ?? null,
          features ?? [],
        ]
      : [offer.id, offer.sdp, sdp ?? null, refused ?? null],
  // What a member signs: the offer's description, which has in it the fingerprint of the key only this connection
  //  holds, so the signature can't be used to connect as that member by anyone who reads it. And the host it is
  //  meant for, so that a host of one room can't pass it on to another room the member is in.
  memberPart = (
    host: string,
    { id, sdp }: { id: string; sdp: string }
  ): unknown => ['link-room member', host, id, sdp];

// Resolves once every candidate has been gathered, or `timeout` has passed: a STUN server that doesn't answer would
//  otherwise hold the description back for as long as the browser keeps trying it.
const gathered = (
  connection: RTCPeerConnection,
  timeout: number
): Promise<void> =>
  new Promise((resolve) => {
    const done = (): void => {
        clearTimeout(timer);
        connection.removeEventListener('icegatheringstatechange', check);
        resolve();
      },
      check = (): void => {
        if (connection.iceGatheringState === 'complete') {
          done();
        }
      },
      timer = setTimeout(done, timeout);

    connection.addEventListener('icegatheringstatechange', check);
    check();
  });

type PeerOptions = {
  codec?: Codec;
  control: boolean;
  member: string | null;
  heartbeat: number;
  unsteadyAfter: number;
  lostAfter: number;
};

const PING = 1,
  PONG = 2;

class RoomPeer extends FramedPipe implements Peer {
  readonly id: string;
  readonly connection: RTCPeerConnection;
  readonly member: string | null;
  #state: PeerState = 'connected';
  #states: Listeners<[PeerState]> = new Listeners();
  #latency: number | null = null;
  #beat: ReturnType<typeof setInterval> | undefined;

  constructor(
    id: string,
    connection: RTCPeerConnection,
    channel: RTCDataChannel,
    { codec, control, member, heartbeat, unsteadyAfter, lostAfter }: PeerOptions
  ) {
    super(channel, { codec, control });

    this.id = id;
    this.connection = connection;
    this.member = member;

    // When anything last arrived, and whether the browser says the connection is interrupted: either makes a peer
    //  unsteady, and it is steady again when neither does.
    let heard = performance.now(),
      interrupted = false;

    // Silence only means something when this end is asking, as an end that isn't asked has no reason to speak.
    const asking = control && heartbeat > 0,
      judge = (): void =>
        this.#become(
          interrupted || (asking && performance.now() - heard > unsteadyAfter)
            ? 'unsteady'
            : 'connected'
        );

    // A channel doesn't always hear that its connection has gone: a peer whose machine vanished leaves it open.
    connection.addEventListener('connectionstatechange', () => {
      if (['failed', 'closed'].includes(connection.connectionState)) {
        this.close();
      }
    });

    connection.addEventListener('iceconnectionstatechange', () => {
      interrupted = connection.iceConnectionState === 'disconnected';
      judge();
    });

    // And a connection whose only channel has closed has nothing left to do.
    this.onClose(() => {
      clearInterval(this.#beat);
      connection.close();
      this.#become('closed');
    });

    this.onActivity(() => {
      heard = performance.now();
      judge();
    });

    // Asking, and answering. The first release does neither, and is judged by what the browser says alone.
    if (!this.control) {
      return;
    }

    const asked = new Map<number, number>();

    let count = 0,
      ticked = performance.now();

    this.onControl((payload) => {
      if (payload[0] === PING) {
        const reply = payload.slice(0, 5);

        reply[0] = PONG;
        this.sendControl(reply);
      } else if (payload[0] === PONG && payload.length >= 5) {
        const sent = asked.get(
          new DataView(payload.buffer, payload.byteOffset).getUint32(1)
        );

        if (sent !== undefined) {
          const took = performance.now() - sent;

          asked.clear();
          this.#latency =
            this.#latency === null ? took : this.#latency * 0.8 + took * 0.2;
        }
      }
    });

    if (asking) {
      this.#beat = setInterval(() => {
        const now = performance.now(),
          // A page that isn't being shown has its timers held back, sometimes for a long while, and a machine that
          //  slept wasn't listening. The time a tick came late by says nothing about the other end, so it isn't
          //  counted as silence, and nothing is judged on a late tick: it only asks again.
          over = now - ticked - heartbeat,
          late = over > heartbeat * 1.5;

        ticked = now;

        if (late) {
          heard = Math.min(now, heard + over);
        } else if (now - heard > lostAfter) {
          this.close();

          return;
        }

        judge();

        const ask = new Uint8Array(5);

        ask[0] = PING;
        new DataView(ask.buffer).setUint32(1, (count = (count + 1) >>> 0));

        if (asked.size > 64) {
          asked.clear();
        }

        asked.set(count, now);
        this.sendControl(ask);
      }, heartbeat);
    }
  }

  get state(): PeerState {
    return this.#state;
  }

  get latency(): number | null {
    return this.#latency;
  }

  onState(handler: (state: PeerState) => void): Disposer {
    return this.#states.add(handler);
  }

  async quality(): Promise<PeerQuality> {
    let route: PeerQuality['route'] = null;

    try {
      const stats = [...(await this.connection.getStats()).values()] as any[],
        byId = new Map(stats.map((stat) => [stat.id, stat])),
        transport = stats.find(({ type }) => type === 'transport'),
        pair =
          byId.get(transport?.selectedCandidatePairId) ??
          stats.find(
            ({ type, nominated, state, selected }) =>
              type === 'candidate-pair' &&
              (selected || (nominated && state === 'succeeded'))
          ),
        kinds = [pair?.localCandidateId, pair?.remoteCandidateId].map(
          (id) => byId.get(id)?.candidateType
        );

      if (kinds.every((kind) => typeof kind === 'string')) {
        route = kinds.includes('relay') ? 'relay' : 'direct';
      }
    } catch {
      // A connection that has closed, or a browser that won't say.
    }

    return {
      state: this.#state,
      latency: this.#latency,
      buffered: this.buffered,
      route,
    };
  }

  override close(): void {
    super.close();
    this.connection.close();
  }

  #become(state: PeerState): void {
    if (this.#state === state || this.#state === 'closed') {
      return;
    }

    this.#state = state;
    this.#states.emit(state);
  }
}

// One channel, agreed by both sides beforehand rather than announced by one of them: ordered and reliable, which is
//  what `createDataChannel` gives unless asked otherwise.
const openChannel = (connection: RTCPeerConnection): RTCDataChannel =>
  connection.createDataChannel('link-room', { negotiated: true, id: 0 });

// Whether the channel opened: `false` when it closed, the connection failed, `timeout` passed or `signal` aborted.
const opened = (
  connection: RTCPeerConnection,
  channel: RTCDataChannel,
  timeout: number,
  signal?: AbortSignal
): Promise<boolean> =>
  new Promise((resolve) => {
    if (channel.readyState === 'open') {
      resolve(true);

      return;
    }

    if (
      signal?.aborted ||
      channel.readyState === 'closed' ||
      connection.connectionState === 'closed'
    ) {
      resolve(false);

      return;
    }

    const yes = (): void => settle(true),
      no = (): void => settle(false),
      state = (): void => {
        if (['failed', 'closed'].includes(connection.connectionState)) {
          settle(false);
        }
      },
      settle = (open: boolean): void => {
        clearTimeout(timer);
        channel.removeEventListener('open', yes);
        channel.removeEventListener('close', no);
        connection.removeEventListener('connectionstatechange', state);
        signal?.removeEventListener('abort', no);
        resolve(open);
      },
      timer = setTimeout(no, timeout);

    channel.addEventListener('open', yes);
    channel.addEventListener('close', no);
    connection.addEventListener('connectionstatechange', state);
    signal?.addEventListener('abort', no);
  });

/** Opens a room and listens for peers until it is closed. With no `secret`, a new one is made. */
export const hostRoom = async ({
  appId,
  signaller,
  secret = createRoomSecret(),
  identity,
  maxPeers = Infinity,
  onPeer,
  rtcConfiguration = defaultRtcConfiguration,
  codec,
  gatherTimeout = 4000,
  connectTimeout = 30_000,
  holdTimeout = 10_000,
  heartbeat = 2000,
  unsteadyAfter = 6000,
  lostAfter = 30_000,
  onWarning,
  onStatus,
  RTCPeerConnection: PeerConnection = globalThis.RTCPeerConnection,
}: RoomOptions & {
  secret?: string;
  /**
   * How long a connection still being made keeps its place in a full room, in milliseconds. After it, the place goes
   * to the next to ask.
   */
  holdTimeout?: number;
  /** The key this host signs its answers with. With none, a new one is made, and old links stop working. */
  identity?: HostIdentity;
  /** How many peers may be in the room at once, counting those still connecting. */
  maxPeers?: number;
  /**
   * Called with each peer once it is connected. One that came with an identity has a `member`: when a member comes
   * back while its last connection is still in the room, that one is closed first, and this is then called with the
   * new one. Nothing sent to the old one is sent again.
   */
  onPeer: (peer: Peer) => void;
}): Promise<HostedRoom> => {
  const { topic, key } = await deriveRoomKeys(appId, secret),
    signing = identity ?? (await createHostIdentity()),
    host = await hostIdOf(signing),
    peers: Set<Peer> = new Set(),
    // Connections that have been answered and haven't opened yet.
    //  Each with when it was begun, oldest first.
    connecting: Map<
      RTCPeerConnection,
      { begun: number; member: string | null }
    > = new Map(),
    // The answer to each offer, by the offer itself: a joiner says its offer again until it hears back, and through
    //  every tracker, and each of those must get the one answer.
    answers: Map<
      string,
      { answer: Promise<string | null>; timer: ReturnType<typeof setTimeout> }
    > = new Map(),
    forget = (offer: string): void => {
      clearTimeout(answers.get(offer)?.timer);
      answers.delete(offer);
    },
    // The offers that members have made, by id. A member's offer gets past a full room to take that member's own
    //  place, so one that is sent again after its answer has been forgotten must not be taken for a new one: whoever
    //  sent it again can't finish the connection, and could hold the place open against the member for good.
    used: Set<string> = new Set(),
    present = (member: string | null): Peer | undefined =>
      member === null
        ? undefined
        : [...peers].find((peer) => peer.member === member);

  let closed = false,
    flooded = false;

  const sealed = async (
      offer: SealedOffer,
      part: { sdp?: string; refused?: string; features?: string[] }
    ): Promise<string> =>
      seal(key, 'answer', {
        v: 1,
        id: offer.id,
        ...part,
        ...(await sign(signing, signedPart(offer, part))),
      } satisfies SealedAnswer),
    accept = async (offer: SealedOffer): Promise<string | null> => {
      // What both ends know, which is said back only to a joiner that said what it knows.
      const features = offer.features?.filter((feature) =>
          FEATURES.includes(feature)
        ),
        member = offer.member
          ? await signerOf(offer.member, memberPart(host, offer))
          : null;

      // Somebody saying they are a member they can't sign as. Let in as nobody, they would be taken for a stranger
      //  by a game that is waiting for that member.
      if (offer.member && member === null) {
        return sealed(offer, { refused: 'identity', features });
      }

      // By all of it, so that nobody can have a member's offer refused by borrowing its id.
      const once = `${member}\n${offer.id}\n${offer.sdp}`;

      // One that has been taken up already is not answered again, in whatever form it comes back: with something the
      //  member didn't sign changed, it is the same offer still. Not answered, and not refused either, as the member
      //  itself may be the second to arrive with it, and will then ask again with another.
      if (member !== null && used.has(once)) {
        return null;
      }

      // A member coming back takes its own place, so its last connection isn't counted against it: that one is
      //  often still here, not yet known to have gone.
      const others = peers.size - (present(member) ? 1 : 0);

      if (others >= maxPeers) {
        return sealed(offer, { refused: 'full', features });
      }

      // A place taken only by a connection still being made is kept for a while, so that a joiner part-way in can't be
      //  pushed out by whoever asks next, and then goes to the newcomer: one that was going to open has nearly always
      //  done so by then, and one that never will mustn't keep the place for as long as it is allowed to try.
      // Nor is any other member's return that is under way while its last connection is still here: when the host's
      //  own network has dropped, everybody comes back at once.
      const arriving = [...connecting.values()].filter(
        (other) => other.member === null || !present(other.member)
      ).length;

      if (others + arriving >= maxPeers) {
        // The oldest of those that are counted: closing one that isn't would free no place.
        const [oldest, { begun }] = [...connecting].find(
          ([, other]) => other.member === null || !present(other.member)
        )!;

        if (Date.now() - begun < holdTimeout) {
          return sealed(offer, { refused: 'full', features });
        }

        connecting.delete(oldest);
        oldest.close();
      }

      if (member !== null) {
        // Only an offer that is taken up is remembered, so that those turned away cost nothing to remember.
        used.add(once);

        if (used.size > USED) {
          used.delete(used.values().next().value!);
        }

        // One return under way for each member: a member may ask as often as it likes, and each asking would
        //  otherwise be another connection held open that is counted against nobody.
        [...connecting].forEach(([earlier, other]) => {
          if (other.member === member) {
            connecting.delete(earlier);
            earlier.close();
          }
        });
      }

      const connection = new PeerConnection(rtcConfiguration),
        stillOpen = (): void => {
          if (closed || !connecting.has(connection)) {
            throw new Error('The connection was given up before it was made.');
          }
        };

      connecting.set(connection, { begun: Date.now(), member });

      try {
        const channel = openChannel(connection);

        await connection.setRemoteDescription({
          type: 'offer',
          sdp: offer.sdp,
        });
        stillOpen();
        await connection.setLocalDescription(await connection.createAnswer());
        stillOpen();
        await gathered(connection, gatherTimeout);
        stillOpen();

        opened(connection, channel, connectTimeout).then((open) => {
          const waiting = connecting.delete(connection);

          if (!open || closed || !waiting) {
            connection.close();

            return;
          }

          // The connection is made, which only the holder of the key in the offer could do: so this is the member,
          //  and whatever connection it had before is finished with.
          const last = present(member);

          if (peers.size - (last ? 1 : 0) >= maxPeers) {
            connection.close();

            return;
          }

          last?.close();

          const peer = new RoomPeer(offer.id, connection, channel, {
            codec,
            control: features?.includes(CONTROL) ?? false,
            member,
            heartbeat,
            unsteadyAfter,
            lostAfter,
          });

          peers.add(peer);
          peer.onClose(() => peers.delete(peer));

          onPeer(peer);
        });

        return await sealed(offer, {
          sdp: connection.localDescription!.sdp,
          features,
        });
      } catch (error) {
        connecting.delete(connection);
        connection.close();
        // It may be tried again, as the answer to it won't be remembered.
        if (member !== null) {
          used.delete(once);
        }

        throw error;
      }
    };

  const session = signaller.listen(
    topic,
    async (text) => {
      const offer = await unseal(key, 'offer', text);

      // Not sealed with this room's key: somebody else's, or a tracker's own traffic.
      if (closed || !isOffer(offer)) {
        return null;
      }

      // The id and the description together, so nobody can have another's answer, or keep it from them, by borrowing
      //  their id.
      //  And all else that it says, so that the same offer with what it knows or who it is from taken out, sent by
      //  somebody who got in first, doesn't have its answer given to the real one.
      const name = `${offer.id}\n${offer.sdp}\n${JSON.stringify([
          offer.features ?? null,
          offer.member ?? null,
        ])}`,
        known = answers.get(name);

      if (known) {
        return known.answer;
      }

      if (answers.size >= ANSWERS) {
        forget(answers.keys().next().value!);

        if (!flooded) {
          flooded = true;

          onWarning?.(
            new Error(
              'The room is being sent more offers than it can remember.'
            )
          );
        }
      }

      const answer = accept(offer);

      answers.set(name, {
        answer,
        timer: setTimeout(() => answers.delete(name), REMEMBERED),
      });

      // An offer that couldn't be answered may be tried again.
      answer.catch(() => {
        if (answers.get(name)?.answer === answer) {
          forget(name);
        }
      });

      return answer;
    },
    { onWarning, onStatus }
  );

  return {
    secret,
    host,
    peers,
    stopListening: () => session.close(),
    close: () => {
      closed = true;
      session.close();

      answers.forEach(({ timer }) => clearTimeout(timer));
      answers.clear();

      [...connecting.keys()].forEach((connection) => connection.close());
      connecting.clear();

      [...peers].forEach((peer) => peer.close());
    },
  };
};

export type JoinState = 'finding' | 'connecting' | 'connected';

/**
 * Joins the room `secret` names, hosted by `host`, and resolves with the host once the connection is open. It rejects
 * with `RoomNotFound` when nobody answers within `timeout`, `ConnectionFailed` when the host answers and the two
 * can't be connected, and `RoomRefused` when the host says no. Only an answer signed by `host` counts as one.
 */
export const joinRoom = async ({
  appId,
  signaller,
  secret,
  host,
  timeout = 60_000,
  offerLifetime = 20_000,
  signal,
  onState,
  rtcConfiguration = defaultRtcConfiguration,
  codec,
  gatherTimeout = 4000,
  connectTimeout = 30_000,
  heartbeat = 2000,
  unsteadyAfter = 6000,
  lostAfter = 30_000,
  identity,
  version = 1,
  onWarning,
  onStatus,
  RTCPeerConnection: PeerConnection = globalThis.RTCPeerConnection,
}: RoomOptions & {
  secret: string;
  /** The id of the host's key, from the link (`readRoomLink`). */
  host: string;
  /** How long to look for the host before giving up, in milliseconds. */
  timeout?: number;
  /** How long one offer is tried before a new one is made, as the addresses in it go stale, in milliseconds. */
  offerLifetime?: number;
  signal?: AbortSignal;
  onState?: (state: JoinState) => void;
  /**
   * Who is joining, from one connection to the next (`createMemberIdentity`). The host sees the same `member` on
   * every connection made with it, so joining again with it after a connection has broken is coming back, and
   * takes the place the last connection had. With none, each connection is a stranger's.
   */
  identity?: MemberIdentity;
  /**
   * What the link says of its host (`readRoomLink`'s `version`). Given 2 or more, only an answer made as this
   * release makes them counts, so nobody between can have the host answer as the first release did: with no
   * questions asked of the peer, and the joiner let in as nobody. Leave it out for a link that doesn't say.
   */
  version?: number;
}): Promise<Peer> => {
  const { topic, key } = await deriveRoomKeys(appId, secret),
    member = identity ? await memberIdOf(identity) : null,
    deadline = Date.now() + timeout;

  onState?.('finding');

  for (;;) {
    signal?.throwIfAborted();

    const connection = new PeerConnection(rtcConfiguration);

    let session: { close(): void } | undefined,
      timer: ReturnType<typeof setTimeout> | undefined,
      abort: (() => void) | undefined,
      kept = false;

    try {
      const channel = openChannel(connection),
        id = crypto.randomUUID();

      await connection.setLocalDescription(await connection.createOffer());
      await gathered(connection, gatherTimeout);

      signal?.throwIfAborted();

      const description = { id, sdp: connection.localDescription!.sdp },
        offer = {
          v: 1,
          ...description,
          features: FEATURES,
          ...(identity
            ? { member: await sign(identity, memberPart(host, description)) }
            : {}),
        } satisfies SealedOffer,
        text = await seal(key, 'offer', offer);

      // Whether the host agreed to control frames, which the first release never does.
      let control = false;

      signal?.throwIfAborted();

      // `true` once the host has answered, `false` when this offer's time ran out unanswered.
      const answered = await new Promise<boolean>((resolve, reject) => {
        let applied = false;

        abort = (): void => reject(signal!.reason);
        signal?.addEventListener('abort', abort);

        if (signal?.aborted) {
          abort();

          return;
        }

        timer = setTimeout(
          () => resolve(false),
          Math.max(0, Math.min(offerLifetime, deadline - Date.now()))
        );

        session = signaller.offer(
          topic,
          text,
          (reply) => {
            (async (): Promise<void> => {
              const answer = await unseal(key, 'answer', reply);

              // Anyone with the link can seal an answer. Only the host can sign one.
              if (
                !isAnswer(answer) ||
                answer.id !== id ||
                (version > 1 && !Array.isArray(answer.features)) ||
                // A host from the first release says nothing of features, and signed what that release signs.
                !(await verify(
                  host,
                  answer,
                  signedPart(
                    Array.isArray(answer.features) ? offer : description,
                    answer
                  )
                )) ||
                applied
              ) {
                return;
              }

              applied = true;
              control = answer.features?.includes(CONTROL) ?? false;

              if (typeof answer.sdp !== 'string') {
                reject(new RoomRefused(answer.refused ?? 'no reason given'));

                return;
              }

              await connection.setRemoteDescription({
                type: 'answer',
                sdp: answer.sdp,
              });

              resolve(true);
            })().catch(reject);
          },
          { onWarning, onStatus }
        );
      });

      session?.close();
      clearTimeout(timer);

      if (answered) {
        onState?.('connecting');

        // Asked the moment it fails, as a connection that has failed soon forgets what it tried.
        let attempts: Promise<string[]> | null = null;

        const failing = (): void => {
          if (
            connection.connectionState === 'failed' ||
            connection.iceConnectionState === 'failed'
          ) {
            attempts ??= tried(connection);
          }
        };

        connection.addEventListener('connectionstatechange', failing);
        connection.addEventListener('iceconnectionstatechange', failing);

        // And every so often before that, to have the last word from before it failed.
        let latest: string[] = [];

        const watching = setInterval(() => {
          if (!attempts) {
            tried(connection).then((lines) => {
              if (lines.some((line) => line.includes(' to '))) {
                latest = lines;
              }
            });
          }
        }, 1000);

        const open = await opened(connection, channel, connectTimeout, signal);

        clearInterval(watching);
        connection.removeEventListener('connectionstatechange', failing);
        connection.removeEventListener('iceconnectionstatechange', failing);
        signal?.throwIfAborted();

        if (!open) {
          const last = await (attempts ?? tried(connection));

          throw new ConnectionFailed(
            'The host answered, but no connection could be made between the two networks.',
            last.some((line) => line.includes(' to ')) || !latest.length
              ? last
              : latest
          );
        }

        onState?.('connected');
        kept = true;

        return new RoomPeer(id, connection, channel, {
          codec,
          control,
          member,
          heartbeat,
          unsteadyAfter,
          lostAfter,
        });
      }

      if (Date.now() >= deadline) {
        throw new RoomNotFound('Nobody answered for that room.');
      }
    } finally {
      session?.close();
      clearTimeout(timer);

      if (abort) {
        signal?.removeEventListener('abort', abort);
      }

      if (!kept) {
        connection.close();
      }
    }
  }
};

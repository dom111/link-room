// How two browsers that can't yet reach each other pass the offer and the answer that let them connect. WebRTC
// leaves this to the application (RFC 9429 §3.1), so it is the part that can be swapped: a tracker, a relay of one's
// own, another tab, or two people pasting text.
//
// Offers and answers are opaque here. The room seals them before they reach a signaller, so one neither reads them
// nor needs to be trusted with them.

export type SignallingSession = {
  close(): void;
};

/** One meeting place, as `signallerFor` would be given it, and how it stands. */
export type MeetingPlace = {
  address: string;
  /** `trying` until it has first connected or failed, and `failing` while it is being tried again. */
  state: 'trying' | 'reachable' | 'failing';
};

/**
 * How a signaller's meeting places stand. `reachable` are connected, `failing` could not be reached or have dropped
 * and are being tried again, and the rest of `total` are being tried for the first time. With `failing` equal to
 * `total`, nobody new can find the room. `places` has each of them by its address.
 */
export type SignallerStatus = {
  reachable: number;
  failing: number;
  total: number;
  places: MeetingPlace[];
};

export type SignallerEvents = {
  /** Called when a session starts and whenever how its meeting places stand changes. */
  onStatus?: (status: SignallerStatus) => void;
  /** Something went wrong that the signaller carries on from: a rendezvous that can't be reached, say. */
  onWarning?: (error: Error) => void;
};

export interface Signaller {
  /**
   * The host's side: stay findable under `topic` until closed. `onOffer` is called for each offer that arrives and
   * resolves with the answer to send back, or `null` to send none.
   */
  listen(
    topic: Uint8Array,
    onOffer: (offer: string) => Promise<string | null>,
    events?: SignallerEvents
  ): SignallingSession;

  /**
   * The joining side: get `offer` to whoever listens under `topic`, and keep trying until closed. `onAnswer` is
   * called for each answer that comes back, and there may be several, not all of them from the host.
   */
  offer(
    topic: Uint8Array,
    offer: string,
    onAnswer: (answer: string) => void,
    events?: SignallerEvents
  ): SignallingSession;
}

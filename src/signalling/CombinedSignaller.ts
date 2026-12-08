import type {
  Signaller,
  SignallerEvents,
  SignallerStatus,
  SignallingSession,
} from './Signaller.ts';

/**
 * Several signallers used as one: a room listens through all of them, and a joiner offers through all of them, so
 * the two meet through whichever both can reach. The same offer may arrive more than once that way, which a room
 * expects. `onStatus` adds up what each says, so a signaller that says nothing isn't in the count.
 */
export class CombinedSignaller implements Signaller {
  #signallers: readonly Signaller[];

  constructor(signallers: readonly Signaller[]) {
    if (signallers.length === 0) {
      throw new TypeError('A combined signaller needs at least one signaller.');
    }

    this.#signallers = signallers;
  }

  listen(
    topic: Uint8Array,
    onOffer: (offer: string) => Promise<string | null>,
    events: SignallerEvents = {}
  ): SignallingSession {
    return this.#all(events, (signaller, each) =>
      signaller.listen(topic, onOffer, each)
    );
  }

  offer(
    topic: Uint8Array,
    offer: string,
    onAnswer: (answer: string) => void,
    events: SignallerEvents = {}
  ): SignallingSession {
    return this.#all(events, (signaller, each) =>
      signaller.offer(topic, offer, onAnswer, each)
    );
  }

  // Starts a session on each signaller, with their counts of meeting places added up into one.
  #all(
    { onWarning, onStatus }: SignallerEvents,
    start: (signaller: Signaller, events: SignallerEvents) => SignallingSession
  ): SignallingSession {
    const counts = new Map<Signaller, SignallerStatus>(),
      // Whoever is told may throw, which mustn't leave sessions started with nobody to close them.
      tell = (): void => {
        try {
          onStatus?.(
            [...counts.values()].reduce(
              (sum, { reachable, failing, total, places }) => ({
                reachable: sum.reachable + reachable,
                failing: sum.failing + failing,
                total: sum.total + total,
                places: [
                  ...sum.places,
                  ...places.map((place) => ({ ...place })),
                ],
              }),
              { reachable: 0, failing: 0, total: 0, places: [] }
            )
          );
        } catch (error) {
          try {
            onWarning?.(error as Error);
          } catch {
            // Nothing more can be done for it.
          }
        }
      };

    // Each says where it stands as it starts, so nothing is passed on until all have: a count of some of them
    //  would look like the whole.
    let started = false;

    const sessions: SignallingSession[] = [];

    try {
      this.#signallers.forEach((signaller) =>
        sessions.push(
          start(signaller, {
            onWarning,
            onStatus: (status) => {
              counts.set(signaller, status);

              if (started) {
                tell();
              }
            },
          })
        )
      );
    } catch (error) {
      // One that won't start mustn't leave the ones before it running with nobody to close them.
      sessions.forEach((session) => session.close());

      throw error;
    }

    started = true;

    if (counts.size) {
      tell();
    }

    return { close: () => sessions.forEach((session) => session.close()) };
  }
}

export default CombinedSignaller;

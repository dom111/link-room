// Sends an offer and its answer through each public meeting place, one at a time, and says which carried it. Run it
// before changing the lists in `src/signalling`: `npm run live`, or `npm run live -- nostr+wss://relay.example` to
// try others. It is not a test, as what it shows is the state of other people's servers.
import {
  publicMqttBrokers,
  publicRendezvous,
  signallerFor,
} from '../src/index.ts';

const addresses = process.argv.slice(2).length
    ? process.argv.slice(2)
    : [...publicRendezvous, ...publicMqttBrokers.map((url) => `mqtt+${url}`)],
  // About the size of a sealed offer.
  offer = 'x'.repeat(2500),
  trip = (address: string): Promise<string> =>
    new Promise((resolve) => {
      const topic = crypto.getRandomValues(new Uint8Array(20)),
        started = Date.now(),
        warnings = new Set<string>(),
        events = {
          onWarning: (error: Error) => warnings.add(error.message),
        },
        host = signallerFor([address], { retry: 4000 }).listen(
          topic,
          async (text) => (text === offer ? `answer to ${text}` : null),
          events
        ),
        done = (result: string): void => {
          clearTimeout(timer);
          host.close();
          guest?.close();
          resolve(
            `${result.padEnd(10)} ${address}${
              warnings.size ? `  (${[...warnings].join('; ')})` : ''
            }`
          );
        },
        timer = setTimeout(() => done('FAILED'), 15_000);

      let guest: { close(): void } | undefined;

      // The host first, as a real one would be.
      setTimeout(() => {
        guest = signallerFor([address], { retry: 4000 }).offer(
          topic,
          offer,
          (answer) =>
            answer === `answer to ${offer}` &&
            done(`ok ${Date.now() - started - 1500}ms`),
          events
        );
      }, 1500);
    });

const results = await Promise.all(addresses.map(trip));

console.log(results.join('\n'));

process.exit(results.some((result) => result.startsWith('FAILED')) ? 1 : 0);

/**
 * @ravileal/event-hub — TypeScript client for the event-hub webhook fan-out hub.
 *
 * Zero runtime dependencies: native `fetch` (Node >= 18) and `node:crypto`.
 */
export { EventHubClient, EventHubError } from './client.js';
export type { EventHubClientOptions, EventPayload } from './client.js';
export { verifyDeliverySignature, signPayload, computeDeliverySignature } from './signature.js';
export { HEADERS, SIGNATURE_PREFIX } from './headers.js';
export type { HeaderName } from './headers.js';
export type {
  AcceptedEvent,
  Delivery,
  DeliveryFilter,
  Health,
  IngestOptions,
  IngestResult,
  Metrics,
  PublishOptions,
  PublishResult,
  Subscriber,
  SubscriberSpec,
  SubscriberSummary,
  Topic,
  TopicWithSubscribers,
} from './types.js';

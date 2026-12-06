import { Badge } from '@ravileal/ui/components/Badge';
import { Card } from '@ravileal/ui/components/Card';
import Legend from '@ravileal/ui/components/Legend';
import Select from '@ravileal/ui/components/Select';
import ToneText from '@ravileal/ui/components/ToneText';

import type { Flow, FlowDelivery, FlowEvent } from '../api';
import { fmtDur, hhmmss, type StateKey } from '../format';
import { RANK, SOURCE_TONE, toneOf } from '../palette';

/** Events per topic the sequence can request; the server clamps to 1..20. */
export const PER_OPTIONS = [3, 5, 10];

interface FlowState {
  k: StateKey;
  label: string;
}

function flowState(status: string, attempts: number): FlowState {
  if (status === 'delivered') return { k: 'ok', label: 'delivered' };
  if (status === 'pending' || status === 'delivering') return { k: 'warn', label: status };
  if (status === 'temporary_failure') {
    return { k: 'warn', label: `retrying${attempts > 1 ? ` ${attempts}x` : ''}` };
  }
  if (status === 'permanent_failure' || status === 'failed') {
    return { k: 'bad', label: String(status).replace('permanent_', '') };
  }
  return { k: 'off', label: status || 'unknown' };
}

/** Card colour = the worst delivery of the event; an event with no delivery is neutral, not "ok". */
function flowEventState(event: FlowEvent): StateKey {
  let worst: StateKey = 'off';
  for (const delivery of event.deliveries ?? []) {
    const key = flowState(delivery.status, delivery.attempts).k;
    if ((RANK[key] ?? 0) > (RANK[worst] ?? 0)) worst = key;
  }
  return worst;
}

function DeliveryRow({ delivery, last }: { delivery: FlowDelivery; last: boolean }) {
  const state = flowState(delivery.status, delivery.attempts);
  const bits = [state.label];
  if (delivery.ms != null) bits.push(fmtDur(delivery.ms));
  else if (delivery.attempts > 1) bits.push(`${delivery.attempts} attempts`);
  if (delivery.exit_code != null && delivery.exit_code !== 0) bits.push(`exit ${delivery.exit_code}`);

  return (
    <li className="hub-delivery">
      <span className="hub-br">{last ? '└▶' : '├▶'}</span>
      <span className="hub-dl-who" title={delivery.subscriber}>
        {delivery.subscriber}
      </span>
      <Badge variant="outline" tone="neutral">
        {delivery.kind}
      </Badge>
      <ToneText className="hub-dl-st" tone={toneOf(state.k)} size="sm" tabular>
        {bits.join(' · ')}
      </ToneText>
    </li>
  );
}

function EventRow({ event, ids }: { event: FlowEvent; ids: Set<number> }) {
  const state = flowEventState(event);
  const source = event.source ?? { kind: 'http', name: null };
  // An event published by the `outputs` sink of a command carries its origin
  // event: indented when the origin is inside the window, a plain reference
  // when it already scrolled out of it.
  const nested = !!(event.cause && ids.has(event.cause.event_id));
  const deliveries = event.deliveries ?? [];

  return (
    <div className={`hub-event hub-event--${state}${nested ? ' hub-event--nested' : ''}`}>
      <div className="hub-when">{hhmmss(event.received_em)}</div>
      <div className="hub-lane">
        <div className="hub-src-row">
          <Badge variant="soft" tone={SOURCE_TONE[source.kind] ?? 'neutral'}>
            {source.kind}
          </Badge>
          {source.name ? <span>{source.name}</span> : null}
          {event.cause ? (
            <span className="hub-cause">
              {`↰ #${event.cause.event_id}`}
              {event.cause.subscriber ? ` via ${event.cause.subscriber}` : ''}
            </span>
          ) : null}
          <span className="hub-ev-id">{`#${event.id}`}</span>
        </div>
        <div className="hub-msg">
          <span className="hub-arr">→</span>
          <span className="hub-msg-topic" title={event.topic}>
            {event.topic}
          </span>
        </div>
        <ul className="hub-deliveries">
          {deliveries.length ? (
            deliveries.map((delivery, index) => (
              <DeliveryRow
                key={delivery.id ?? index}
                delivery={delivery}
                last={index === deliveries.length - 1}
              />
            ))
          ) : (
            <li className="hub-note">no subscriber on this topic</li>
          )}
        </ul>
      </div>
    </div>
  );
}

const LEGEND = [
  { label: 'delivered', tone: 'success' as const },
  { label: 'queued / retrying', tone: 'warning' as const },
  { label: 'failed', tone: 'danger' as const },
  { label: 'no subscriber', tone: 'neutral' as const },
];

interface SequenceViewProps {
  /** Topic names, taken from `/status` (the same list that feeds the graph). */
  topics: string[];
  per: number;
  topic: string;
  flow: Flow | null;
  error: string | null;
  onPer: (per: number) => void;
  onTopic: (topic: string) => void;
}

/**
 * The Sequence tab: one card per EVENT, its deliveries underneath.
 *
 * `/flow` is the source, not `/deliveries`: the window is cut per topic, so a hub
 * with a 15 s sampler still shows real flow instead of 40 ticks of one topic.
 */
export default function SequenceView({
  topics,
  per,
  topic,
  flow,
  error,
  onPer,
  onTopic,
}: SequenceViewProps) {
  const events = flow?.events ?? [];
  const ids = new Set(events.map((event) => event.id));
  const stamp = events.length
    ? `${events.length} events · ${flow?.per_topic ?? per}/topic`
    : 'no events';

  return (
    <div>
      <Card padding="none">
        <div className="hub-seq-head">
          <Select
            ariaLabel="topic filter"
            className="hub-select"
            size="sm"
            value={topic}
            onChange={(value) => onTopic(String(value))}
            options={[
              { value: '', label: 'all topics' },
              ...topics.map((name) => ({ value: name, label: name })),
            ]}
          />
          <Select
            ariaLabel="events per topic"
            className="hub-select hub-select-narrow"
            size="sm"
            value={per}
            onChange={(value) => onPer(Number(value) || 3)}
            options={PER_OPTIONS.map((count) => ({ value: count, label: `${count}/topic` }))}
          />
          <span className="hub-stamp">{stamp}</span>
        </div>
        {error ? (
          <div className="hub-empty-row">{`flow unavailable: ${error}`}</div>
        ) : events.length ? (
          events.map((event) => <EventRow key={event.id} event={event} ids={ids} />)
        ) : (
          <div className="hub-empty-row">no events yet</div>
        )}
      </Card>
      <Legend items={LEGEND} note="time runs top to bottom" />
    </div>
  );
}

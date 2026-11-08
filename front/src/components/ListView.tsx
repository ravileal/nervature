import { Badge } from '@ravileal/ui/components/Badge';
import { CardHeader, Section } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';
import { ListRow } from '@ravileal/ui/components/ListScreen';
import StatusDot from '@ravileal/ui/components/StatusDot';
import ToneText from '@ravileal/ui/components/ToneText';

import type { Subscriber, Topic } from '../api';
import { rel, stateOf } from '../format';
import { toneOf } from '../palette';

/** The muted second line of a subscriber row: probe result and last run, one line. */
function detailOf(sub: Subscriber): string {
  if (sub.kind === 'webhook') {
    const bits: string[] = [];
    if (sub.probe && sub.probe.ms != null) bits.push(`${sub.probe.ms} ms`);
    if (sub.probe && sub.probe.detail) bits.push(sub.probe.detail);
    if (sub.last) bits.push(`last ${sub.last.status} ${rel(sub.last.updated_at)}`);
    return bits.join(' · ');
  }
  if (!sub.last) return 'no runs yet';
  return `${rel(sub.last.updated_at)}${sub.last.error ? ` · ${sub.last.error}` : ''}`;
}

function SubscriberRow({ sub }: { sub: Subscriber }) {
  const state = stateOf(sub);
  const detail = detailOf(sub);

  return (
    <ListRow
      className={`hub-row${sub.active === false ? ' hub-retired' : ''}`}
      style={{ alignItems: 'flex-start', gap: 10, padding: '10px 20px' }}
    >
      <StatusDot className="hub-row-dot" tone={toneOf(state.k)} title={state.label} />
      <div className="hub-who">
        <div className="hub-name">
          <span>{sub.name}</span>
          <Badge variant="outline" tone="neutral">
            {sub.kind}
          </Badge>
        </div>
        <div className="hub-target" title={sub.target ?? ''}>
          {sub.target}
        </div>
      </div>
      <div className="hub-right">
        <ToneText tone={toneOf(state.k)} size="md">
          {state.label}
        </ToneText>
        <div className="hub-sub" title={detail}>
          {detail}
        </div>
      </div>
    </ListRow>
  );
}

function TopicBlock({ topic }: { topic: Topic }) {
  const subscribers = topic.subscribers ?? [];
  const online = subscribers.filter((sub) => stateOf(sub).k === 'ok').length;
  const lastEvent = topic.last_event_at ? `last event ${rel(topic.last_event_at)}` : 'no events yet';

  return (
    <section className="hub-topic">
      <CardHeader
        title={topic.name}
        subtitle={topic.description ?? undefined}
        actions={
          <div className="hub-topic-count">
            <span>{subscribers.length ? `${online}/${subscribers.length} ok` : '—'}</span>
            <span>{lastEvent}</span>
            <span>{`${topic.events || 0} events`}</span>
          </div>
        }
      />
      {subscribers.length ? (
        subscribers.map((sub) => <SubscriberRow key={sub.id} sub={sub} />)
      ) : (
        <div className="hub-empty-row">no subscribers</div>
      )}
    </section>
  );
}

interface ListViewProps {
  topics: Topic[];
}

/**
 * The List tab: one block per topic, one row per connection point.
 *
 * Every row is a pure function of the `/status` JSON, so a test can render the
 * whole view to a string and count rows.
 */
export default function ListView({ topics }: ListViewProps) {
  return (
    <Section title="Connection points" contentClassName="hub-flush">
      {topics.length ? (
        topics.map((topic) => <TopicBlock key={topic.id} topic={topic} />)
      ) : (
        <EmptyState title="no topics declared" description="publish to a topic and it shows up here" />
      )}
    </Section>
  );
}

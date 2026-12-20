import Alert from '@ravileal/ui/components/Alert';
import { Badge } from '@ravileal/ui/components/Badge';
import { Section } from '@ravileal/ui/components/Card';
import Button from '@ravileal/ui/components/Button';
import EmptyState from '@ravileal/ui/components/EmptyState';
import Select from '@ravileal/ui/components/Select';
import StatusDot from '@ravileal/ui/components/StatusDot';
import type { Tone } from '@ravileal/ui';

import { useState } from 'react';

import type {
  PipelineEventRow,
  PipelineEventsPage,
  PipelineQueue,
  QueueLock,
  QueuePipelineConfig,
  QueueRun,
} from '../api';
import { hhmmss, rel, short } from '../format';

/**
 * The queue, as a pure function of the two reads it renders (`/pipeline-queue`
 * and `/pipeline-events`). The App owns the fetches and the 10 s tick, exactly
 * like the Pipelines tab: every state here is a prop, so the view renders to a
 * string with `react-dom/server` and the tests mount it with props.
 *
 * Single decision points, each in one place:
 * - `statusRank`/`queueTone` — the display order and colour of a run status;
 * - `blockedOnText` — the only place that interprets `blocked_on` JSON;
 * - the event filters are internal UI state, applied to the fetched page.
 */

/** Display order of the non-terminal statuses the hub reports; unknown last. */
const STATUS_ORDER = ['running', 'waiting_lock', 'waiting_dependencies', 'waiting', 'queued'];

function statusRank(status: string): number {
  const index = STATUS_ORDER.indexOf(String(status || '').toLowerCase());
  return index === -1 ? STATUS_ORDER.length : index;
}

function queueTone(status: string): Tone {
  const s = String(status || '').toLowerCase();
  if (s === 'running') return 'info';
  if (s === 'queued' || s.startsWith('waiting')) return 'warning';
  return 'neutral';
}

function describeBlocker(item: unknown): string {
  if (typeof item === 'string') return item;
  if (item && typeof item === 'object') {
    const o = item as Record<string, unknown>;
    if (typeof o.resource === 'string') {
      const parts = [o.resource];
      const details: string[] = [];
      if (o.run_id != null) details.push(`run #${String(o.run_id)}`);
      if (typeof o.pipeline === 'string' && o.pipeline) details.push(o.pipeline);
      if (details.length > 0) parts.push(`(${details.join(', ')})`);
      return parts.join(' ');
    }
    if (typeof o.pipeline === 'string' || typeof o.reason === 'string') {
      const head = typeof o.pipeline === 'string' ? o.pipeline : '';
      const reason = typeof o.reason === 'string' ? o.reason : '';
      const details: string[] = [];
      if (typeof o.service === 'string' && o.service && o.service !== head) details.push(o.service);
      if (o.run_id != null) details.push(`run #${String(o.run_id)}`);
      const tail = details.length > 0 ? ` (${details.join(', ')})` : '';
      return [head, reason].filter((v) => v !== '').join(': ') + tail;
    }
    try {
      return JSON.stringify(o);
    } catch {
      return '[blocked]';
    }
  }
  if (item == null) return '';
  return String(item);
}

function describeBlockers(items: unknown[]): string {
  return items.map(describeBlocker).filter((v) => v.trim() !== '').join(', ');
}

/**
 * Reads `blocked_on` with the run-detail convention: parsed JSON
 * (`{resources:[...]}` / `{dependencies:[...]}`), a raw string fallback, or
 * nothing. The only place the blocker shape is interpreted.
 */
export function blockedOnText(blockedOn: unknown): string | null {
  if (blockedOn == null) return null;
  if (typeof blockedOn === 'string') {
    const trimmed = blockedOn.trim();
    if (trimmed === '') return null;
    // Defensive: accept a JSON-encoded string payload.
    if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
      try {
        return blockedOnText(JSON.parse(trimmed));
      } catch {
        return trimmed;
      }
    }
    return trimmed;
  }
  if (Array.isArray(blockedOn)) {
    const text = describeBlockers(blockedOn);
    return text !== '' ? `bloqueado por: ${text}` : null;
  }
  if (typeof blockedOn === 'object') {
    const obj = blockedOn as Record<string, unknown>;
    if (Array.isArray(obj.resources) && obj.resources.length > 0) {
      return `bloqueado por: ${describeBlockers(obj.resources)}`;
    }
    if (Array.isArray(obj.dependencies) && obj.dependencies.length > 0) {
      return `depende de: ${describeBlockers(obj.dependencies)}`;
    }
    // Defensive: a single rich blocker object (no wrapping array).
    const single = describeBlocker(obj);
    if (single && single !== '{}' && single !== '[blocked]') {
      const label = typeof obj.resource === 'string' ? 'bloqueado por' : 'depende de';
      return `${label}: ${single}`;
    }
  }
  return null;
}

function asArray<T>(value: unknown): T[] {
  return Array.isArray(value) ? (value as T[]) : [];
}

function isBlocked(run: QueueRun): boolean {
  return String(run.status || '').toLowerCase().startsWith('waiting') || blockedOnText(run.blocked_on) != null;
}

/** Distinct values in first-appearance order: deterministic for a given page. */
function distinct(values: Array<string | null>): string[] {
  const seen: string[] = [];
  for (const value of values) {
    if (value != null && value !== '' && !seen.includes(value)) seen.push(value);
  }
  return seen;
}

export interface QueueViewProps {
  /** `GET /pipeline-queue` payload; null until it lands (or when it failed). */
  queue?: PipelineQueue | null;
  queueError?: string | null;
  /** `GET /pipeline-events` page; independent of the queue (degraded states). */
  events?: PipelineEventsPage | null;
  eventsError?: string | null;
  /** Initial (non-background) load in flight. */
  loading?: boolean;
  /** A retry is in flight: the retry buttons disable so a double click cannot double-fetch. */
  retrying?: boolean;
  onRetry?: () => void;
}

export default function QueueView({
  queue,
  queueError = null,
  events = null,
  eventsError = null,
  loading = false,
  retrying = false,
  onRetry,
}: QueueViewProps) {
  const [pipelineFilter, setPipelineFilter] = useState('');
  const [statusFilter, setStatusFilter] = useState('');

  const pipelines = asArray<QueuePipelineConfig>(queue?.pipelines);
  const runs = asArray<QueueRun>(queue?.runs);
  const locks = asArray<QueueLock>(queue?.locks);
  const eventList = asArray<PipelineEventRow>(events?.events);

  const sortedRuns = [...runs].sort(
    (a, b) => statusRank(a.status) - statusRank(b.status) || Number(a.id) - Number(b.id),
  );

  const serviceOf = (slug: string): string =>
    pipelines.find((pipeline) => pipeline.slug === slug)?.service ?? slug;
  const stackOf = (slug: string): string | null =>
    pipelines.find((pipeline) => pipeline.slug === slug)?.stack ?? null;

  const pipelineOptions = distinct(eventList.map((event) => event.pipeline));
  const statusOptions = distinct(eventList.map((event) => event.status));

  const filteredEvents = eventList.filter(
    (event) =>
      (!pipelineFilter || event.pipeline === pipelineFilter) &&
      (!statusFilter || event.status === statusFilter),
  );

  const anyDependencies = pipelines.some((pipeline) => asArray<string>(pipeline.depends_on).length > 0);
  const queueEmpty =
    queue != null &&
    queueError == null &&
    sortedRuns.length === 0 &&
    locks.length === 0 &&
    eventList.length === 0;

  const handleRetry = () => {
    if (retrying) return;
    onRetry?.();
  };

  const retryButton = (
    <Button variant="secondary" size="sm" onClick={handleRetry} disabled={retrying}>
      tentar de novo
    </Button>
  );

  return (
    <div className="hub-queue">
      <div className="hub-queue-status" aria-live="polite">
        {loading && queue == null && queueError == null ? (
          <div className="hub-empty-row">carregando fila…</div>
        ) : null}
        {queueError != null ? (
          <Alert tone="danger" title="fila indisponível" action={retryButton}>
            {queueError}
          </Alert>
        ) : null}
        {queueEmpty ? <EmptyState title="fila sem trabalho" description="nenhum run ativo, lock ou evento" /> : null}
      </div>

      {queue != null ? (
        <>
          <Section
            title="Runs ativos"
            subtitle={`${sortedRuns.length} runs`}
            contentClassName="hub-flush"
          >
            {sortedRuns.length ? (
              sortedRuns.map((run) => {
                const blocked = blockedOnText(run.blocked_on);
                const stack = stackOf(run.pipeline);
                return (
                  <div
                    key={run.id}
                    className={`hub-queue-run${isBlocked(run) ? ' hub-queue-run--blocked' : ''}`}
                  >
                    <StatusDot
                      className="hub-row-dot"
                      tone={queueTone(run.status)}
                      title={run.status}
                      label={run.status}
                    />
                    <div className="hub-who">
                      <div className="hub-name">
                        <span>{`#${run.id}`}</span>
                        <span>{run.pipeline}</span>
                        {stack ? (
                          <Badge variant="outline" tone="neutral">
                            {stack}
                          </Badge>
                        ) : null}
                      </div>
                      <div className="hub-target" title={run.commit ?? ''}>
                        {`${run.commit ? short(run.commit, 9) : '—'} · ${run.environment ?? '—'} · ${serviceOf(run.pipeline)}`}
                      </div>
                      {run.waiting_reason ? (
                        <div className="hub-sub" title={run.waiting_reason}>
                          {run.waiting_reason}
                        </div>
                      ) : null}
                      {blocked ? (
                        <div className="hub-sub" title="blocked_on">
                          {blocked}
                        </div>
                      ) : null}
                    </div>
                    <div className="hub-right">
                      <Badge variant="soft" tone={queueTone(run.status)}>
                        {run.status}
                      </Badge>
                    </div>
                  </div>
                );
              })
            ) : (
              <div className="hub-empty-row">nenhum run ativo</div>
            )}
          </Section>

          <Section title="Locks" subtitle={`${locks.length} locks`} contentClassName="hub-flush">
            {locks.length ? (
              <table className="hub-queue-table hub-queue-locks">
                <thead>
                  <tr>
                    <th scope="col">Recurso</th>
                    <th scope="col">Holder</th>
                    <th scope="col">Expira</th>
                    <th scope="col">Renovado</th>
                  </tr>
                </thead>
                <tbody>
                  {locks.map((lock) => (
                    <tr key={lock.resource}>
                      <td className="hub-queue-mono">{lock.resource}</td>
                      <td>{`#${lock.run_id} · ${lock.pipeline}`}</td>
                      <td className="hub-queue-num" title={lock.expires_at}>
                        {rel(lock.expires_at)}
                      </td>
                      <td className="hub-queue-num" title={lock.renewed_at}>
                        {rel(lock.renewed_at)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            ) : (
              <div className="hub-empty-row">nenhum lock ativo</div>
            )}
          </Section>

          <Section
            title="Dependências"
            subtitle={`${pipelines.length} pipelines`}
            contentClassName="hub-flush"
          >
            {pipelines.length === 0 ? (
              <div className="hub-empty-row">nenhum pipeline declarado</div>
            ) : !anyDependencies ? (
              <div className="hub-empty-row">nenhuma dependência declarada</div>
            ) : (
              <ul className="hub-queue-deps">
                {pipelines.map((pipeline) => {
                  const deps = asArray<string>(pipeline.depends_on);
                  return (
                    <li className="hub-queue-dep" key={pipeline.slug}>
                      <span className="hub-queue-mono">{pipeline.slug}</span>
                      <span aria-hidden="true">→</span>
                      <span className="hub-queue-mono">{deps.length ? deps.join(', ') : '—'}</span>
                    </li>
                  );
                })}
              </ul>
            )}
          </Section>
        </>
      ) : null}

      <Section
        title="Eventos"
        subtitle={eventsError == null ? `${filteredEvents.length}/${eventList.length}` : undefined}
        contentClassName="hub-flush"
        actions={
          eventList.length ? (
            <div className="hub-queue-filters">
              <Select
                ariaLabel="filtro de pipeline"
                className="hub-select"
                size="sm"
                value={pipelineFilter}
                onChange={(value) => setPipelineFilter(String(value))}
                options={[
                  { value: '', label: 'all pipelines' },
                  ...pipelineOptions.map((name) => ({ value: name, label: name })),
                ]}
              />
              <Select
                ariaLabel="filtro de status"
                className="hub-select hub-select-narrow"
                size="sm"
                value={statusFilter}
                onChange={(value) => setStatusFilter(String(value))}
                options={[
                  { value: '', label: 'all statuses' },
                  ...statusOptions.map((name) => ({ value: name, label: name })),
                ]}
              />
            </div>
          ) : null
        }
      >
        {eventsError != null ? (
          <div className="hub-queue-events-error hub-empty-row">
            {`eventos indisponíveis: ${eventsError} `}
            {retryButton}
          </div>
        ) : events == null && loading ? (
          <div className="hub-empty-row">carregando eventos…</div>
        ) : eventList.length === 0 ? (
          <div className="hub-empty-row">nenhum evento ainda</div>
        ) : filteredEvents.length === 0 ? (
          <div className="hub-empty-row">nenhum evento com esse filtro</div>
        ) : (
          <table className="hub-queue-table hub-queue-events">
            <thead>
              <tr>
                <th scope="col">Hora</th>
                <th scope="col">Tipo</th>
                <th scope="col">Run</th>
                <th scope="col">Pipeline</th>
                <th scope="col">Stage</th>
                <th scope="col">Status</th>
              </tr>
            </thead>
            <tbody>
              {filteredEvents.map((event) => (
                <tr key={event.id} title={event.error ?? undefined}>
                  <td className="hub-queue-num" title={rel(event.timestamp)}>
                    {hhmmss(event.timestamp)}
                  </td>
                  <td>
                    <Badge variant="soft" tone="neutral">
                      {event.type}
                    </Badge>
                  </td>
                  <td className="hub-queue-num">{event.run_id != null ? `#${event.run_id}` : '—'}</td>
                  <td>{event.pipeline ?? '—'}</td>
                  <td>{event.stage ?? '—'}</td>
                  <td>{event.status ?? '—'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </Section>
    </div>
  );
}
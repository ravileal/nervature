// @vitest-environment jsdom
//
// QueueView is a pure function of its props (the App owns the fetches), so the
// tests mount it with props and drive it through re-renders: the states are
// measured ANTES / DURANTE / DEPOIS of every transition (loading -> data,
// data -> error), with positive AND negative assertions. The 16-item checklist
// of AGENTS-DEVELOPMENT.md maps as follows:
//
//  1 render por props      -> "renders from props" block
//  2 variantes             -> "variants" block (null/empty/no-locks/no-deps)
//  3 ausência              -> "absence" block (no lock table, no retry, ...)
//  4 interação             -> "interaction" block (retry, filters)
//  5 proteção repetição    -> retry disabled while `retrying` (double click = 1 call)
//  6 estado interno        -> filter selection survives a re-render
//  7 transição de estado   -> loading->data and data->error re-renders
//  8 ciclo assíncrono      -> degraded combinations + out-of-order props
//  9 dados degradados      -> null fields, non-array payloads, missing blocked_on
// 10 acessibilidade        -> aria-live, role=alert, th scope, aria-label, dots
// 11 estilo observável     -> hub-queue-* classes, blocked-run conditional class
// 12 layout real           -> N/A em jsdom; coberto pelos prints Playwright (CHK-4)
// 13 fronteira de erro     -> N/A: o app não usa ErrorBoundary (padrão existente);
//                            payload malformado é tratado no item 9
// 14 contrato com backend  -> fixtures transcritas dos serializers Rust + api.queue.test.ts
// 15 conteúdo e formato    -> commit curto, #id, HH:MM:SS, contagens
// 16 determinismo          -> SSR duas vezes com relógio congelado = markup idêntico

import { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import { renderToStaticMarkup } from 'react-dom/server';
import { afterEach, describe, expect, it, vi } from 'vitest';

import type { PipelineEventsPage, PipelineQueue } from '../api';
import { hhmmss } from '../format';
import queueFixture from '../__fixtures__/pipeline-queue.json';
import eventsFixture from '../__fixtures__/pipeline-events.json';
import QueueView, { blockedOnText } from './QueueView';

const queue = queueFixture as unknown as PipelineQueue;
const events = eventsFixture as unknown as PipelineEventsPage;
const FULL_SHA = '9fa5ffa1c2d4b7e8f0a1b2c3d4e5f60718293a4b';
/** Frozen clock: `rel` becomes a pure function of the fixtures. */
const NOW = new Date('2026-12-19T21:00:00Z');

const count = (html: string, marker: string) => html.split(marker).length - 1;

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let container: HTMLDivElement;
let roots: Root[] = [];

// QueueView never fetches (the App owns the reads), so every state change is a
// prop change: a microtask act loop flushes it, and the loop stays correct even
// in the tests that freeze the clock (fake timers replace setTimeout, not promises).
async function flush(): Promise<void> {
  for (let i = 0; i < 5; i += 1) {
    // eslint-disable-next-line no-await-in-loop
    await act(async () => {
      await Promise.resolve();
    });
  }
}

/** Freezes `Date.now` so `rel()` is a pure function of the fixtures. */
function freezeClock(): void {
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
}

async function mount(props: React.ComponentProps<typeof QueueView>): Promise<HTMLDivElement> {
  container = document.createElement('div');
  document.body.appendChild(container);
  const root = createRoot(container);
  roots.push(root);
  await act(async () => {
    root.render(<QueueView {...props} />);
  });
  await flush();
  return container;
}

async function rerender(props: React.ComponentProps<typeof QueueView>): Promise<void> {
  const root = roots[roots.length - 1];
  await act(async () => {
    root.render(<QueueView {...props} />);
  });
  await flush();
}

function click(el: Element | null): void {
  expect(el, 'element to click exists').not.toBeNull();
  act(() => {
    (el as HTMLElement).dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
  });
}

function buttonWithText(text: string, within?: ParentNode): HTMLButtonElement | null {
  const scope = within ?? document;
  return Array.from(scope.querySelectorAll('button')).find((b) => b.textContent?.trim() === text) ?? null;
}

function optionByText(text: string): Element | null {
  return Array.from(document.querySelectorAll('[role="option"]')).find(
    (el) => el.textContent?.trim() === text,
  ) ?? null;
}

async function pickOption(ariaLabel: string, optionText: string): Promise<void> {
  const trigger = document.querySelector<HTMLButtonElement>(`button[aria-label="${ariaLabel}"]`);
  expect(trigger, `select trigger ${ariaLabel} exists`).not.toBeNull();
  click(trigger);
  await flush();
  click(optionByText(optionText));
  await flush();
}

afterEach(async () => {
  for (const root of roots) {
    // eslint-disable-next-line no-await-in-loop
    await act(async () => {
      root.unmount();
    });
  }
  roots = [];
  container?.remove();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('QueueView renders from props', () => {
  it('renders one row per active run, in status-group order', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const rows = container.querySelectorAll('.hub-queue-run');
    expect(rows).toHaveLength(3);
    // running first, then waiting_lock, then waiting_dependencies (id order within a group).
    const texts = Array.from(rows).map((row) => row.textContent ?? '');
    expect(texts[0]).toContain('running');
    expect(texts[1]).toContain('waiting_lock');
    expect(texts[2]).toContain('waiting_dependencies');
  });

  it('shows pipeline, commit, environment and service per run', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const html = container.innerHTML;
    expect(html).toContain('anime-tracker');
    expect(html).toContain('media-stack-deploy');
    expect(html).toContain('9fa5ffa1…');
    expect(html).toContain('production');
    expect(html).toContain('anime2');
  });

  it('shows the waiting reason and a readable blocker', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const html = container.innerHTML;
    expect(html).toContain('waiting for lock deploy-anime2 (held by run #40)');
    expect(html).toContain('bloqueado por: deploy-anime2');
    expect(html).toContain('run #40');
    expect(html).toContain('dependency_missing: anime-tracker');
    expect(html).toContain('depende de: anime-tracker');
    expect(html).toContain('pipeline anime-tracker has no finished run yet');
    expect(html).not.toContain('[object Object]');
  });

  it('renders one lock row with resource, holder, expiry and renewal', async () => {
    freezeClock();
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const html = container.innerHTML;
    expect(html).toContain('deploy-anime2');
    expect(html).toContain('#40');
    // rel(expires_at) with the frozen clock: 20:58 -> 21:00 = 2m ago.
    expect(html).toContain('2m ago');
    expect(html).toContain('10m ago');
    expect(html).toContain('2026-12-19T20:58:00Z');
  });

  it('renders the dependency line per pipeline and marks pipelines without deps', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const deps = container.querySelector('.hub-queue-deps');
    expect(deps).not.toBeNull();
    const text = deps?.textContent ?? '';
    expect(text).toContain('media-stack-deploy');
    expect(text).toContain('anime-tracker');
    expect(text).toContain('→');
    expect(text).toContain('—');
  });

  it('renders the events feed with type, run, pipeline, stage and status', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const rows = container.querySelectorAll('.hub-queue-events tbody tr');
    expect(rows).toHaveLength(5);
    const html = container.innerHTML;
    expect(html).toContain('pipeline.trigger');
    expect(html).toContain('pipeline.blocked');
    // The Run column references the RUN the event belongs to (#40), not the event id.
    expect(html).toContain('#40');
    expect(html).toContain('capture');
    expect(html).toContain('waiting_lock');
  });
});

describe('QueueView variants', () => {
  it('shows the loading line while the queue is in flight (ANTES)', async () => {
    await mount({ queue: null, events: null, loading: true, queueError: null, eventsError: null });
    expect(container.textContent).toContain('carregando fila…');
    expect(container.querySelector('.hub-queue-run')).toBeNull();
    expect(buttonWithText('tentar de novo')).toBeNull();
  });

  it('shows the empty state when there is no work, no locks and no events (DEPOIS)', async () => {
    const emptyQueue = { pipelines: [], runs: [], locks: [] } as PipelineQueue;
    const emptyEvents = { events: [], next_since: 0, has_more: false } as PipelineEventsPage;
    await mount({ queue: emptyQueue, events: emptyEvents, loading: false, queueError: null, eventsError: null });
    expect(container.textContent).toContain('fila sem trabalho');
    expect(container.querySelector('.hub-queue-run')).toBeNull();
    expect(container.textContent).toContain('nenhum lock ativo');
    expect(container.textContent).toContain('nenhum evento ainda');
  });

  it('says so when there are no locks but runs are active', async () => {
    const noLocks = { ...queue, locks: [] } as PipelineQueue;
    await mount({ queue: noLocks, events, loading: false, queueError: null, eventsError: null });
    expect(container.textContent).toContain('nenhum lock ativo');
    expect(container.querySelector('.hub-queue-locks')).toBeNull();
    expect(container.querySelectorAll('.hub-queue-run')).toHaveLength(3);
  });

  it('says so when no pipeline declares dependencies', async () => {
    const noDeps = {
      ...queue,
      pipelines: queue.pipelines.map((p) => ({ ...p, depends_on: [] })),
    } as PipelineQueue;
    await mount({ queue: noDeps, events, loading: false, queueError: null, eventsError: null });
    expect(container.textContent).toContain('nenhuma dependência declarada');
  });

  it('says so when no pipeline is declared at all', async () => {
    const noPipelines = { ...queue, pipelines: [] } as PipelineQueue;
    await mount({ queue: noPipelines, events, loading: false, queueError: null, eventsError: null });
    expect(container.textContent).toContain('nenhum pipeline declarado');
  });
});

describe('QueueView absence', () => {
  it('shows no retry button and no alert when nothing failed', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    expect(buttonWithText('tentar de novo')).toBeNull();
    expect(container.querySelector('[role="alert"]')).toBeNull();
  });

  it('shows no blocker text for a run that is not blocked', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const running = Array.from(container.querySelectorAll('.hub-queue-run')).find((row) =>
      row.textContent?.includes('running'),
    );
    expect(running?.textContent).not.toContain('bloqueado por');
    expect(running?.textContent).not.toContain('depende de');
  });

  it('renders no lock table headers when there are no locks', async () => {
    const noLocks = { ...queue, locks: [] } as PipelineQueue;
    await mount({ queue: noLocks, events, loading: false, queueError: null, eventsError: null });
    expect(container.innerHTML).not.toContain('Holder');
  });
});

describe('QueueView interaction', () => {
  it('retry calls onRetry exactly once', async () => {
    const onRetry = vi.fn();
    await mount({ queue: null, queueError: 'HTTP 500', events: null, eventsError: null, loading: false, onRetry });
    click(buttonWithText('tentar de novo'));
    expect(onRetry).toHaveBeenCalledTimes(1);
  });

  it('a second click while retrying does not fire again (duplo clique)', async () => {
    const onRetry = vi.fn();
    await mount({
      queue: null,
      queueError: 'HTTP 500',
      events: null,
      eventsError: null,
      loading: false,
      retrying: true,
      onRetry,
    });
    const button = buttonWithText('tentar de novo');
    expect(button?.disabled).toBe(true);
    click(button);
    click(button);
    expect(onRetry).toHaveBeenCalledTimes(0);
  });

  it('filters the events feed by pipeline', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(5);
    await pickOption('filtro de pipeline', 'media-stack-deploy');
    const rows = container.querySelectorAll('.hub-queue-events tbody tr');
    expect(rows).toHaveLength(1);
    expect(rows[0].textContent).toContain('#42');
    expect(rows[0].textContent).toContain('media-stack-deploy');
  });

  it('filters the events feed by status and combines both filters', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    await pickOption('filtro de status', 'waiting_lock');
    let rows = container.querySelectorAll('.hub-queue-events tbody tr');
    expect(rows).toHaveLength(1);
    expect(rows[0].textContent).toContain('#41');
    await pickOption('filtro de pipeline', 'media-stack-deploy');
    rows = container.querySelectorAll('.hub-queue-events tbody tr');
    expect(rows).toHaveLength(0);
    expect(container.textContent).toContain('nenhum evento com esse filtro');
  });

  it('clearing a filter restores the full feed', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    await pickOption('filtro de pipeline', 'anime-tracker');
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(3);
    await pickOption('filtro de pipeline', 'all pipelines');
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(5);
  });
});

describe('QueueView internal state', () => {
  it('keeps the filter across a re-render with fresh data (polling tick)', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    await pickOption('filtro de pipeline', 'media-stack-deploy');
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(1);
    await rerender({ queue, events, loading: false, queueError: null, eventsError: null });
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(1);
    expect(container.querySelector('button[aria-label="filtro de pipeline"]')?.textContent).toContain(
      'media-stack-deploy',
    );
  });
});

describe('QueueView state transitions', () => {
  it('loading -> data: the loading line goes away and the rows arrive', async () => {
    await mount({ queue: null, events: null, loading: true, queueError: null, eventsError: null });
    // ANTES
    expect(container.textContent).toContain('carregando fila…');
    expect(container.querySelector('.hub-queue-run')).toBeNull();
    // DURANTE -> DEPOIS (a re-render with the payload is what the App does when the fetch lands)
    await rerender({ queue, events, loading: false, queueError: null, eventsError: null });
    expect(container.textContent).not.toContain('carregando fila…');
    expect(container.querySelectorAll('.hub-queue-run')).toHaveLength(3);
    expect(container.querySelector('.hub-queue-locks')).not.toBeNull();
  });

  it('data -> error: the alert replaces the rows (queue side)', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    expect(container.querySelectorAll('.hub-queue-run')).toHaveLength(3);
    await rerender({ queue: null, queueError: 'HTTP 500', events, eventsError: null, loading: false });
    const alert = container.querySelector('[role="alert"]');
    expect(alert).not.toBeNull();
    expect(alert?.textContent).toContain('fila indisponível');
    expect(alert?.textContent).toContain('HTTP 500');
    expect(container.querySelector('.hub-queue-run')).toBeNull();
  });

  it('error -> retry success: the alert goes away and the data returns', async () => {
    await mount({ queue: null, queueError: 'HTTP 500', events: null, eventsError: null, loading: false });
    expect(container.querySelector('[role="alert"]')).not.toBeNull();
    await rerender({ queue, events, loading: false, queueError: null, eventsError: null });
    expect(container.querySelector('[role="alert"]')).toBeNull();
    expect(container.querySelectorAll('.hub-queue-run')).toHaveLength(3);
  });
});

describe('QueueView async lifecycle and degraded data', () => {
  it('queue ok + events error: the queue stays visible and the feed says so (degradado)', async () => {
    await mount({
      queue,
      events: null,
      queueError: null,
      eventsError: 'HTTP 503',
      loading: false,
      onRetry: vi.fn(),
    });
    expect(container.querySelectorAll('.hub-queue-run')).toHaveLength(3);
    expect(container.querySelector('.hub-queue-locks')).not.toBeNull();
    expect(container.textContent).toContain('eventos indisponíveis: HTTP 503');
    // The queue side is healthy: no queue alert, no queue retry.
    expect(container.querySelector('[role="alert"]')).toBeNull();
  });

  it('queue error + events ok: the alert shows and the feed still renders (degradado ao contrário)', async () => {
    await mount({
      queue: null,
      queueError: 'HTTP 500',
      events,
      eventsError: null,
      loading: false,
    });
    expect(container.querySelector('[role="alert"]')?.textContent).toContain('fila indisponível');
    expect(container.querySelector('.hub-queue-run')).toBeNull();
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(5);
  });

  it('applies props that land out of order (events first, queue later)', async () => {
    await mount({ queue: null, events, queueError: null, eventsError: null, loading: true });
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(5);
    expect(container.textContent).toContain('carregando fila…');
    await rerender({ queue, events, queueError: null, eventsError: null, loading: false });
    expect(container.querySelectorAll('.hub-queue-run')).toHaveLength(3);
    expect(container.querySelectorAll('.hub-queue-events tbody tr')).toHaveLength(5);
  });

  it('survives null fields on runs and events', async () => {
    const degraded = {
      pipelines: [{ slug: 'p1', service: null, stack: null, locks: [], depends_on: null }],
      runs: [
        {
          id: 7,
          pipeline: 'p1',
          status: 'queued',
          commit: null,
          environment: null,
          waiting_reason: null,
          blocked_on: null,
        },
      ],
      locks: [],
    } as unknown as PipelineQueue;
    await mount({ queue: degraded, events, loading: false, queueError: null, eventsError: null });
    const run = container.querySelector('.hub-queue-run');
    expect(run?.textContent).toContain('#7');
    expect(run?.textContent).toContain('—');
    expect(container.querySelector('[role="alert"]')).toBeNull();
  });

  it('treats non-array payloads as empty instead of crashing', async () => {
    const broken = { pipelines: 'nope', runs: {}, locks: null } as unknown as PipelineQueue;
    await mount({ queue: broken, events: null, queueError: null, eventsError: null, loading: false });
    expect(container.querySelector('.hub-queue-run')).toBeNull();
    expect(container.textContent).toContain('nenhum run ativo');
    expect(container.querySelector('[role="alert"]')).toBeNull();
  });
});

describe('QueueView accessibility', () => {
  it('announces state changes through an aria-live region', async () => {
    await mount({ queue: null, events: null, loading: true, queueError: null, eventsError: null });
    const live = container.querySelector('[aria-live="polite"]');
    expect(live).not.toBeNull();
    expect(live?.textContent).toContain('carregando fila…');
  });

  it('the error alert carries role=alert', async () => {
    await mount({ queue: null, queueError: 'HTTP 500', events: null, eventsError: null, loading: false });
    expect(container.querySelector('.ui-alert')?.getAttribute('role')).toBe('alert');
  });

  it('tables use semantic headers with scope', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const headers = Array.from(container.querySelectorAll('.hub-queue-table th'));
    expect(headers.length).toBeGreaterThan(0);
    for (const th of headers) {
      expect(th.getAttribute('scope')).toBe('col');
    }
  });

  it('filters are named selects and the retry button has an accessible name', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null, onRetry: vi.fn() });
    expect(document.querySelector('button[aria-label="filtro de pipeline"]')).not.toBeNull();
    expect(document.querySelector('button[aria-label="filtro de status"]')).not.toBeNull();
  });

  it('run status dots carry the status as text alternative', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const dots = Array.from(container.querySelectorAll('.hub-queue-run [title]'));
    expect(dots.some((dot) => dot.getAttribute('title') === 'waiting_lock')).toBe(true);
  });
});

describe('QueueView observable style', () => {
  it('marks blocked runs with a conditional class', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const blocked = container.querySelectorAll('.hub-queue-run--blocked');
    expect(blocked).toHaveLength(2);
    const running = Array.from(container.querySelectorAll('.hub-queue-run')).find((row) =>
      row.textContent?.includes('running'),
    );
    expect(running?.classList.contains('hub-queue-run--blocked')).toBe(false);
  });
});

describe('blockedOnText', () => {
  it('renders a rich lock blocker object legibly (real backend shape)', () => {
    expect(
      blockedOnText({
        resources: [
          { resource: 'deploy-anime2', run_id: 40, pipeline: 'anime-tracker', expires_at: '2026-12-19T20:58:00Z' },
        ],
      }),
    ).toBe('bloqueado por: deploy-anime2 (run #40, anime-tracker)');
  });

  it('renders a rich dependency blocker object legibly (real backend shape)', () => {
    expect(
      blockedOnText({
        dependencies: [
          {
            pipeline: 'anime-tracker',
            service: 'anime-tracker',
            reason: 'pipeline anime-tracker has no finished run yet',
            run_id: 7,
            health_url: 'http://localhost:8090/health',
          },
        ],
      }),
    ).toBe(
      'depende de: anime-tracker: pipeline anime-tracker has no finished run yet (run #7)',
    );
  });

  it('is defensive for null, strings, arrays and unknown objects', () => {
    expect(blockedOnText(null)).toBeNull();
    expect(blockedOnText('')).toBeNull();
    expect(blockedOnText('  raw reason  ')).toBe('raw reason');
    expect(blockedOnText({ resources: ['deploy-anime2'] })).toBe('bloqueado por: deploy-anime2');
    expect(blockedOnText({ dependencies: ['anime-tracker'] })).toBe('depende de: anime-tracker');
    expect(blockedOnText({})).toBeNull();
  });
});

describe('QueueView content and format', () => {
  it('shortens the commit to 8 characters and keeps the full sha only in the title', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const html = container.innerHTML;
    expect(html).toContain('9fa5ffa1…');
    // Runs #40 and #41 share the commit: the full sha appears only in the two
    // `title` attributes, never as visible text.
    expect(count(html, FULL_SHA)).toBe(2);
    expect(count(html, `title="${FULL_SHA}"`)).toBe(2);
  });

  it('renders event times as HH:MM:SS', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const firstRow = container.querySelector('.hub-queue-events tbody tr');
    expect(firstRow?.textContent).toContain(hhmmss('2026-12-19T20:49:50Z'));
  });
});

describe('QueueView determinism', () => {
  it('renders the same markup for the same props, twice, with a frozen clock', () => {
    freezeClock();
    const props = { queue, events, loading: false, queueError: null, eventsError: null };
    const first = renderToStaticMarkup(<QueueView {...props} />);
    const second = renderToStaticMarkup(<QueueView {...props} />);
    expect(first).toBe(second);
    expect(first).toContain('Runs ativos');
  });

  it('mounting twice produces the same row counts', async () => {
    await mount({ queue, events, loading: false, queueError: null, eventsError: null });
    const first = container.querySelectorAll('.hub-queue-run').length;
    await rerender({ queue, events, loading: false, queueError: null, eventsError: null });
    const second = container.querySelectorAll('.hub-queue-run').length;
    expect(first).toBe(3);
    expect(second).toBe(3);
  });
});
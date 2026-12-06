import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import type { Topic } from '../api';
import GraphView from './GraphView';

const topics: Topic[] = [
  {
    id: 1,
    name: 'deployments',
    description: 'deploy events',
    events: 12,
    last_event_at: '2026-05-20T10:00:00Z',
    subscribers: [
      {
        id: 10,
        name: 'deploy-hook',
        kind: 'webhook',
        target: 'http://svc/hook',
        active: true,
        probe: { online: true, ms: 42, detail: null },
        last: { status: 'delivered', updated_at: '2026-05-20T10:00:00Z', error: null },
      },
      {
        id: 11,
        name: 'audit-cmd',
        kind: 'command',
        target: '/usr/bin/audit',
        active: true,
        probe: null,
        last: { status: 'failed', updated_at: '2026-05-20T09:00:00Z', error: 'exit 1' },
      },
    ],
  },
  {
    id: 2,
    name: 'alerts',
    description: null,
    events: 0,
    last_event_at: null,
    subscribers: [
      {
        id: 20,
        name: 'pager',
        kind: 'webhook',
        target: 'http://pager/hook',
        active: false,
        probe: { online: false, ms: null, detail: 'timeout' },
        last: null,
      },
    ],
  },
];

const count = (html: string, marker: string) => html.split(marker).length - 1;

describe('GraphView', () => {
  it('renders a real graph with topic and subscriber nodes', () => {
    const html = renderToStaticMarkup(<GraphView topics={topics} />);
    expect(html).toContain('hub-graph');
    expect(html).toContain('<svg');
    expect(html).toContain('data-node-kind="topic"');
    expect(html).toContain('data-node-kind="subscriber"');
    // 2 topics + 3 subscribers
    expect(count(html, 'data-graph-node="true"')).toBe(5);
  });

  it('renders edges from topics to subscribers', () => {
    const html = renderToStaticMarkup(<GraphView topics={topics} />);
    expect(count(html, 'data-testid="graph-edge"')).toBe(3);
  });

  it('renders edges with arrow markers and no fill', () => {
    const html = renderToStaticMarkup(<GraphView topics={topics} />);
    expect(html).toContain('url(#hub-graph-arrow');
    expect(html).toContain('fill="none"');
  });

  it('shows topic/subscriber counts and event counts', () => {
    const html = renderToStaticMarkup(<GraphView topics={topics} />);
    expect(html).toContain('2 topics');
    expect(html).toContain('3 subscribers');
    expect(html).toContain('12 events');
    expect(html).toContain('0 events');
  });

  it('shows node names and status metadata', () => {
    const html = renderToStaticMarkup(<GraphView topics={topics} />);
    expect(html).toContain('deployments');
    expect(html).toContain('alerts');
    expect(html).toContain('deploy-hook');
    expect(html).toContain('audit-cmd');
    expect(html).toContain('pager');
    // subscriber states from stateOf: webhook probe online => online, command last failed => last run failed, inactive => retired
    expect(html).toContain('online');
    expect(html).toContain('last run failed');
    expect(html).toContain('retired');
  });

  it('renders pan/zoom controls', () => {
    const html = renderToStaticMarkup(<GraphView topics={topics} />);
    expect(html).toContain('aria-label="Fit graph"');
    expect(html).toContain('aria-label="Reset graph zoom"');
    expect(html).toContain('>fit<');
    expect(html).toContain('>reset<');
  });

  it('renders nodes as accessible buttons', () => {
    const html = renderToStaticMarkup(<GraphView topics={topics} />);
    expect(html).toContain('role="button"');
    expect(html).toContain('tabindex="0"');
    expect(html).toContain('aria-label="topic deployments"');
    expect(html).toContain('aria-label="subscriber deploy-hook"');
  });

  it('renders empty state when there are no topics', () => {
    const html = renderToStaticMarkup(<GraphView topics={[]} />);
    expect(html).toContain('no topics yet');
    expect(html).not.toContain('hub-graph-viewport');
  });
});

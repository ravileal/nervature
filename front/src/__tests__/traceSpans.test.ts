import { describe, expect, it } from 'vitest';

import {
  capSpans,
  flameTree,
  isValidTraceId,
  normalizeSpan,
  waterfallRows,
} from '../traceSpans';
import type { SpanView } from '../traceSpans';

const span = (over: Partial<SpanView>): SpanView => ({
  span_id: 'aa01',
  parent_span_id: null,
  name: 'root',
  start_ns: 1_000_000_000,
  duration_ns: 100_000_000,
  status: 'ok',
  attributes: null,
  service: 'svc',
  created_at: '2026-12-12T00:00:00Z',
  ...over,
});

describe('isValidTraceId', () => {
  it('accepts 32 lower hex', () => {
    expect(isValidTraceId('4bf92f3577b34da6a3ce929d0e0e4736')).toBe(true);
  });
  it('rejects short, upper, all-zero, and junk', () => {
    expect(isValidTraceId('4bf9')).toBe(false);
    expect(isValidTraceId('4BF92F3577B34DA6A3CE929D0E0E4736')).toBe(false);
    expect(isValidTraceId('00000000000000000000000000000000')).toBe(false);
    expect(isValidTraceId('not-a-trace')).toBe(false);
    expect(isValidTraceId('')).toBe(false);
  });
});

describe('waterfallRows', () => {
  const spans = [
    span({ span_id: 'child', parent_span_id: 'root', start_ns: 1_100_000_000, duration_ns: 50_000_000, name: 'child' }),
    span({ span_id: 'root', start_ns: 1_000_000_000, duration_ns: 400_000_000, name: 'root' }),
    span({ span_id: 'zero', parent_span_id: 'root', start_ns: 1_200_000_000, duration_ns: 0, name: 'zero' }),
  ];

  it('sorts by start and computes left/width fractions of the window', () => {
    const rows = waterfallRows(spans);
    expect(rows.map((r) => r.span.span_id)).toEqual(['root', 'child', 'zero']);
    expect(rows[0]).toMatchObject({ leftPct: 0, widthPct: 100, depth: 0 });
    expect(rows[1]).toMatchObject({ leftPct: 25, widthPct: 12.5, depth: 1 });
  });

  it('marks zero-duration spans', () => {
    const rows = waterfallRows(spans);
    expect(rows[2].zero).toBe(true);
    expect(rows[0].zero).toBe(false);
  });

  it('handles empty input', () => {
    expect(waterfallRows([])).toEqual([]);
  });
});

describe('flameTree', () => {
  const spans = [
    span({ span_id: 'root', start_ns: 0, duration_ns: 400, name: 'root' }),
    span({ span_id: 'a', parent_span_id: 'root', start_ns: 100, duration_ns: 100, name: 'a' }),
    span({ span_id: 'b', parent_span_id: 'root', start_ns: 200, duration_ns: 200, name: 'b' }),
    span({ span_id: 'a1', parent_span_id: 'a', start_ns: 110, duration_ns: 40, name: 'a1' }),
    span({ span_id: 'orphan', parent_span_id: 'missing', start_ns: 0, duration_ns: 400, name: 'orphan' }),
  ];

  it('nests children under their parent and promotes orphans to roots', () => {
    const roots = flameTree(spans);
    expect(roots.map((n) => n.span.span_id)).toEqual(['root', 'orphan']);
    expect(roots[0].children.map((c) => c.span.span_id)).toEqual(['a', 'b']);
    expect(roots[0].children[0].children.map((c) => c.span.span_id)).toEqual(['a1']);
  });

  it('widths are fractions of the whole window', () => {
    const roots = flameTree(spans);
    expect(roots[0].widthPct).toBe(100);
    expect(roots[0].children[0]).toMatchObject({ offsetPct: 25, widthPct: 25 });
    expect(roots[0].children[1]).toMatchObject({ offsetPct: 50, widthPct: 50 });
  });
});

describe('capSpans', () => {
  it('caps rows and reports the hidden count', () => {
    const many = Array.from({ length: 250 }, (_, i) =>
      span({ span_id: `s${i}`, start_ns: i * 10, duration_ns: 5 }),
    );
    const capped = capSpans(many, 200);
    expect(capped.shown).toHaveLength(200);
    expect(capped.hidden).toBe(50);
  });
  it('hidden is zero under the cap', () => {
    expect(capSpans([span({})], 200).hidden).toBe(0);
  });
});

describe('normalizeSpan', () => {
  it('accepts a backend-shaped span and nulls odd attributes', () => {
    const ok = normalizeSpan({
      span_id: 'aa01',
      parent_span_id: null,
      name: 'hub.ingest',
      start_ns: 10,
      duration_ns: 5,
      status: 'ok',
      attributes: { 'http.route': '/ingest' },
      service: 'nervature-hub',
      created_at: '2026-12-12T00:00:00Z',
    });
    expect(ok?.name).toBe('hub.ingest');
    expect(ok?.attributes).toEqual({ 'http.route': '/ingest' });
    const bad = normalizeSpan({ span_id: 'x', attributes: 'nope' });
    expect(bad?.attributes).toBeNull();
  });
  it('rejects rows without a string span_id', () => {
    expect(normalizeSpan({ name: 'x' })).toBeNull();
    expect(normalizeSpan(null)).toBeNull();
  });
});

import { aggRows, normalizeFlame } from '../traceSpans';
import type { FlameAggNode } from '../traceSpans';

const agg = (name: string, value_ns: number, count: number, children: FlameAggNode[] = []): FlameAggNode => ({
  name,
  value_ns,
  count,
  children,
});

describe('aggRows', () => {
  const root = agg('all', 1000, 5, [
    agg('svc-a', 700, 3, [
      agg('hop', 700, 3, [agg('/run', 400, 2), agg('172.23.0.9:8481', 300, 1)]),
    ]),
    agg('svc-b', 300, 2, [agg('task', 300, 2, [agg('(sem rota)', 300, 2)])]),
  ]);

  it('lays children side by side with widths over the root total', () => {
    const rows = aggRows(root);
    expect(rows.map((r) => r.node.name)).toEqual(['all', 'svc-a', 'hop', '/run', '172.23.0.9:8481', 'svc-b', 'task', '(sem rota)']);
    expect(rows[0]).toMatchObject({ depth: 0, leftPct: 0, widthPct: 100 });
    expect(rows[1]).toMatchObject({ depth: 1, leftPct: 0, widthPct: 70 });
    expect(rows[3]).toMatchObject({ depth: 3, leftPct: 0, widthPct: 40 });
    expect(rows[4]).toMatchObject({ depth: 3, leftPct: 40, widthPct: 30 });
    expect(rows[5]).toMatchObject({ depth: 1, leftPct: 70, widthPct: 30 });
  });

  it('empty root yields just the zero row', () => {
    const rows = aggRows(agg('all', 0, 0));
    expect(rows).toHaveLength(1);
    expect(rows[0].node).toMatchObject({ name: 'all', count: 0 });
    expect(rows[0].widthPct).toBe(0);
  });
});

describe('normalizeFlame', () => {
  it('accepts the backend tree and defaults junk to an empty root', () => {
    const tree = normalizeFlame({
      name: 'all', value_ns: 10, count: 1,
      children: [{ name: 'svc', value_ns: 10, count: 1, children: [] }],
    });
    expect(tree.children[0].name).toBe('svc');
    expect(normalizeFlame(null)).toEqual({ name: 'all', value_ns: 0, count: 0, children: [] });
    expect(normalizeFlame({ name: 'x' }).children).toEqual([]);
  });
});

import { aggLevels } from '../traceSpans';

describe('aggLevels (icicle por profundidade)', () => {
  const root = agg('all', 1000, 5, [
    agg('svc-a', 700, 3, [
      agg('hop', 700, 3, [agg('/run', 400, 2), agg('172.23.0.9:8481', 300, 1)]),
    ]),
    agg('svc-b', 300, 2, [agg('task', 300, 2, [agg('(sem rota)', 300, 2)])]),
  ]);

  it('root occupies the full width on the top level', () => {
    const levels = aggLevels(root);
    expect(levels.map((l) => l.depth)).toEqual([0, 1, 2, 3]);
    expect(levels[0].rows).toHaveLength(1);
    expect(levels[0].rows[0]).toMatchObject({ leftPct: 0, widthPct: 100 });
  });

  it('children sit side by side inside the parent width and sum to it', () => {
    const levels = aggLevels(root);
    const level1 = levels[1].rows;
    expect(level1.map((r) => r.node.name)).toEqual(['svc-a', 'svc-b']);
    expect(level1[0]).toMatchObject({ leftPct: 0, widthPct: 70 });
    expect(level1[1]).toMatchObject({ leftPct: 70, widthPct: 30 });
    // A soma dos filhos particiona exatamente a largura do pai.
    expect(level1.reduce((acc, r) => acc + r.widthPct, 0)).toBe(100);
    const hopChildren = levels[3].rows.filter((r) => r.path.includes('hop'));
    expect(hopChildren.reduce((acc, r) => acc + r.widthPct, 0)).toBe(70);
    expect(hopChildren[0]).toMatchObject({ leftPct: 0, widthPct: 40 });
    expect(hopChildren[1]).toMatchObject({ leftPct: 40, widthPct: 30 });
  });

  it('no segment escapes the root width at any level', () => {
    for (const level of aggLevels(root)) {
      for (const row of level.rows) {
        expect(row.leftPct + row.widthPct).toBeLessThanOrEqual(100);
      }
    }
  });
});

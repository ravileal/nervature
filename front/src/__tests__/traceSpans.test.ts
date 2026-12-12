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

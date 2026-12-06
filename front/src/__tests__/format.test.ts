import { describe, expect, it } from 'vitest';

import type { Activity, Subscriber } from '../api';
import {
  esc,
  fmtDur,
  hhmmss,
  lastResult,
  rel,
  short,
  stateOf,
  uptime,
  whenNext,
} from '../format';

// A frozen clock: every relative helper takes `now`, so nothing here depends on
// when the suite runs.
const NOW = Date.parse('2026-11-07T20:00:00Z');

function subscriber(overrides: Partial<Subscriber>): Subscriber {
  return {
    id: 1,
    name: 'sub',
    kind: 'webhook',
    target: 'http://example/ingest',
    active: true,
    probe: null,
    last: null,
    ...overrides,
  };
}

function activity(overrides: Partial<Activity>): Activity {
  return {
    slug: 'health',
    name: 'Health',
    status: 'active',
    next_run_at: null,
    last_run_at: null,
    runs_count: 0,
    max_runs: null,
    last_run: null,
    ...overrides,
  };
}

describe('esc', () => {
  it('escapes the five HTML characters', () => {
    expect(esc('<a href="x">&\'')).toBe('&lt;a href=&quot;x&quot;&gt;&amp;&#39;');
  });

  it('renders null and undefined as an empty string', () => {
    expect(esc(null)).toBe('');
    expect(esc(undefined)).toBe('');
    expect(esc(0)).toBe('0');
  });
});

describe('short', () => {
  it('keeps a string that fits', () => {
    expect(short('media.episode', 13)).toBe('media.episode');
  });

  it('counts the ellipsis inside the limit', () => {
    expect(short('media.episode', 8)).toBe('media.e…');
    expect(short('media.episode', 8)).toHaveLength(8);
  });

  it('treats null as empty', () => {
    expect(short(null, 5)).toBe('');
  });
});

describe('rel', () => {
  it('returns "never" for a missing timestamp', () => {
    expect(rel(null, NOW)).toBe('never');
    expect(rel('', NOW)).toBe('never');
    expect(rel(undefined, NOW)).toBe('never');
  });

  it('returns the raw input when it cannot be parsed', () => {
    expect(rel('not-a-date', NOW)).toBe('not-a-date');
  });

  it('counts seconds, then rounds to minutes, hours and days', () => {
    expect(rel('2026-11-07T19:59:30Z', NOW)).toBe('30s ago');
    expect(rel('2026-11-07T19:59:01Z', NOW)).toBe('59s ago');
    // 90 s rounds to 2 minutes: the vanilla page rounded, it did not floor.
    expect(rel('2026-11-07T19:58:30Z', NOW)).toBe('2m ago');
    expect(rel('2026-11-07T19:15:00Z', NOW)).toBe('45m ago');
    expect(rel('2026-11-07T16:00:00Z', NOW)).toBe('4h ago');
    expect(rel('2026-11-05T20:00:00Z', NOW)).toBe('2d ago');
  });

  it('clamps a future timestamp to 0s', () => {
    expect(rel('2026-11-07T20:00:30Z', NOW)).toBe('0s ago');
  });
});

describe('uptime', () => {
  it('returns an empty string for a missing value', () => {
    expect(uptime(null)).toBe('');
    expect(uptime(undefined)).toBe('');
  });

  it('uses one unit below an hour, two above', () => {
    expect(uptime(45)).toBe('45s');
    expect(uptime(59)).toBe('59s');
    expect(uptime(90)).toBe('1m');
    expect(uptime(3600)).toBe('1h 0m');
    expect(uptime(7200)).toBe('2h 0m');
    expect(uptime(3900)).toBe('1h 5m');
    expect(uptime(90000)).toBe('1d 1h');
  });

  it('floors a negative duration to zero', () => {
    expect(uptime(-5)).toBe('0s');
  });
});

describe('stateOf', () => {
  it('marks an inactive subscriber as retired before anything else', () => {
    expect(stateOf(subscriber({ active: false }))).toEqual({ k: 'off', label: 'retired' });
  });

  it('judges a webhook by its probe', () => {
    expect(stateOf(subscriber({ probe: null }))).toEqual({ k: 'unk', label: 'not probed' });
    expect(stateOf(subscriber({ probe: { online: true, ms: 4, detail: null } }))).toEqual({
      k: 'ok',
      label: 'online',
    });
    expect(stateOf(subscriber({ probe: { online: false, ms: null, detail: 'connect' } }))).toEqual({
      k: 'bad',
      label: 'offline',
    });
  });

  it('judges a command by its last run', () => {
    const command = (status?: string) =>
      subscriber({
        kind: 'command',
        last: status ? { status, updated_at: '2026-11-07T19:00:00Z', error: null } : null,
      });
    expect(stateOf(command())).toEqual({ k: 'unk', label: 'never ran' });
    expect(stateOf(command('delivered'))).toEqual({ k: 'ok', label: 'last run ok' });
    expect(stateOf(command('pending'))).toEqual({ k: 'warn', label: 'queued' });
    expect(stateOf(command('delivering'))).toEqual({ k: 'warn', label: 'queued' });
    expect(stateOf(command('permanent_failure'))).toEqual({
      k: 'bad',
      label: 'last run permanent_failure',
    });
  });
});

describe('whenNext', () => {
  it('has no label without a slot', () => {
    expect(whenNext(null, NOW)).toEqual({ k: 'off', label: 'sem próximo' });
  });

  it('shows an unparseable slot verbatim', () => {
    expect(whenNext('tomorrow', NOW)).toEqual({ k: 'off', label: 'tomorrow' });
  });

  it('keeps a late slot visible as late', () => {
    expect(whenNext('2026-11-07T19:59:00Z', NOW)).toEqual({ k: 'late', label: 'atrasado' });
  });

  it('counts up to the next slot', () => {
    expect(whenNext('2026-11-07T20:00:30Z', NOW)).toEqual({ k: 'soon', label: 'em instantes' });
    expect(whenNext('2026-11-07T20:05:00Z', NOW)).toEqual({ k: 'near', label: 'em 5 min' });
    expect(whenNext('2026-11-07T23:00:00Z', NOW)).toEqual({ k: 'near', label: 'em 3 h' });
    expect(whenNext('2026-11-10T20:00:00Z', NOW)).toEqual({ k: 'near', label: 'em 3 d' });
  });
});

describe('lastResult', () => {
  it('greys a paused or finished activity even when it has a run', () => {
    const run = { status: 'published', started_at: '2026-11-07T19:00:00Z', detail: 'ok' };
    expect(lastResult(activity({ status: 'paused', last_run: run }), NOW).k).toBe('off');
    expect(lastResult(activity({ status: 'paused', last_run: run }), NOW).label).toBe(
      'pausado · 1h ago',
    );
    expect(lastResult(activity({ status: 'finished' }), NOW).label).toBe('encerrado');
  });

  it('reports a missing run', () => {
    expect(lastResult(activity({}), NOW)).toEqual({ k: 'unk', label: 'nunca rodou', tip: '' });
  });

  it('maps the run status to a tone and carries the detail as the tooltip', () => {
    const withRun = (status: string) =>
      lastResult(
        activity({
          last_run: { status, started_at: '2026-11-07T19:59:00Z', detail: 'HTTP 500' },
        }),
        NOW,
      );
    expect(withRun('published')).toEqual({ k: 'ok', label: 'publicado · 1m ago', tip: 'HTTP 500' });
    expect(withRun('error')).toEqual({ k: 'bad', label: 'erro · 1m ago', tip: 'HTTP 500' });
    expect(withRun('running')).toEqual({ k: 'warn', label: 'executando · 1m ago', tip: 'HTTP 500' });
    expect(withRun('skipped')).toEqual({ k: 'off', label: 'skipped · 1m ago', tip: 'HTTP 500' });
  });
});

describe('fmtDur', () => {
  it('renders an empty string for a missing measurement', () => {
    expect(fmtDur(null)).toBe('');
    expect(fmtDur(undefined)).toBe('');
  });

  it('stays in milliseconds below one second', () => {
    expect(fmtDur(0)).toBe('0 ms');
    expect(fmtDur(4.4)).toBe('4 ms');
    expect(fmtDur(999)).toBe('999 ms');
  });

  it('switches to seconds with two decimals below ten', () => {
    expect(fmtDur(2310)).toBe('2.31 s');
    expect(fmtDur(2000)).toBe('2 s');
    expect(fmtDur(1050)).toBe('1.05 s');
  });

  it('drops to one decimal from ten seconds up', () => {
    expect(fmtDur(10000)).toBe('10.0 s');
    expect(fmtDur(40000)).toBe('40.0 s');
  });
});

describe('hhmmss', () => {
  it('renders the local wall clock', () => {
    const local = new Date(2026, 10, 7, 13, 4, 5);
    expect(hhmmss(local.toISOString())).toBe('13:04:05');
  });

  it('renders an empty string for a missing or unparseable stamp', () => {
    expect(hhmmss(null)).toBe('');
    expect(hhmmss('')).toBe('');
    expect(hhmmss('nope')).toBe('');
  });
});

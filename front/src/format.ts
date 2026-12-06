// Pure helpers, ported verbatim from the vanilla page (`static/dashboard.html`).
//
// Same input -> same string, including the quirky bits: `rel` ROUNDS (so 90 s
// reads "2m ago"), `uptime` FLOORS, and `fmtDur` keeps two decimals below ten
// seconds and drops a trailing zero tail. The only change is the optional
// `now` argument, so the tests can freeze the clock without faking Date.

import type { Activity, Subscriber } from './api';

/** HTML escaping. React escapes on its own; kept because the port is verbatim. */
export function esc(value: unknown): string {
  return String(value == null ? '' : value).replace(/[&<>"']/g, (char) => {
    const map: Record<string, string> = {
      '&': '&amp;',
      '<': '&lt;',
      '>': '&gt;',
      '"': '&quot;',
      "'": '&#39;',
    };
    return map[char] ?? char;
  });
}

/** Truncates to `n` characters counting the ellipsis. */
export function short(value: unknown, n: number): string {
  const text = String(value == null ? '' : value);
  return text.length > n ? `${text.slice(0, n - 1)}…` : text;
}

/** Relative time for a timestamp: `12s ago`, `3m ago`, `2d ago`. */
export function rel(iso: string | null | undefined, now: number = Date.now()): string {
  if (!iso) return 'never';
  const at = Date.parse(iso);
  if (Number.isNaN(at)) return iso;
  const seconds = Math.max(0, Math.round((now - at) / 1000));
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.round(minutes / 60);
  if (hours < 24) return `${hours}h ago`;
  return `${Math.round(hours / 24)}d ago`;
}

/** Process uptime, two units at most: `45s`, `12m`, `3h 4m`, `1d 2h`. */
export function uptime(seconds: number | null | undefined): string {
  if (seconds == null) return '';
  const total = Math.max(0, Number(seconds));
  if (total < 60) return `${total}s`;
  const minutes = Math.floor(total / 60);
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m`;
  return `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

export type StateKey = 'ok' | 'warn' | 'bad' | 'off' | 'unk';

export interface State {
  k: StateKey;
  label: string;
}

/**
 * State of ONE connection point. A webhook is judged by the probe taken right
 * now; a command has no network destination to probe, so it is judged by its
 * last run.
 */
export function stateOf(sub: Subscriber): State {
  if (sub.active === false) return { k: 'off', label: 'retired' };
  if (sub.kind === 'webhook') {
    if (!sub.probe) return { k: 'unk', label: 'not probed' };
    return sub.probe.online ? { k: 'ok', label: 'online' } : { k: 'bad', label: 'offline' };
  }
  const status = sub.last?.status;
  if (!status) return { k: 'unk', label: 'never ran' };
  if (status === 'delivered') return { k: 'ok', label: 'last run ok' };
  if (status === 'pending' || status === 'delivering') return { k: 'warn', label: 'queued' };
  return { k: 'bad', label: `last run ${status}` };
}

export type WhenKey = 'off' | 'near' | 'soon' | 'late';

export interface When {
  k: WhenKey;
  label: string;
}

/**
 * When the activity fires next, in relative time. A slot already in the past is
 * NOT hidden: it means the scheduler has not woken up yet, which is exactly what
 * the operator needs to see.
 */
export function whenNext(iso: string | null | undefined, now: number = Date.now()): When {
  if (!iso) return { k: 'off', label: 'sem próximo' };
  const at = Date.parse(iso);
  if (Number.isNaN(at)) return { k: 'off', label: iso };
  const seconds = Math.round((at - now) / 1000);
  if (seconds < 0) return { k: 'late', label: 'atrasado' };
  if (seconds < 60) return { k: 'soon', label: 'em instantes' };
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return { k: 'near', label: `em ${minutes} min` };
  const hours = Math.round(minutes / 60);
  if (hours < 24) return { k: 'near', label: `em ${hours} h` };
  return { k: 'near', label: `em ${Math.round(hours / 24)} d` };
}

export interface LastResult extends State {
  tip: string;
}

/** Result of the last slot: published = ok, error = bad, paused/finished = grey. */
export function lastResult(activity: Activity, now: number = Date.now()): LastResult {
  const run = activity.last_run;
  const when = run ? ` · ${rel(run.started_at, now)}` : '';
  const tip = run?.detail ?? '';
  if (activity.status === 'paused') return { k: 'off', label: `pausado${when}`, tip };
  if (activity.status === 'finished') return { k: 'off', label: `encerrado${when}`, tip };
  if (!run) return { k: 'unk', label: 'nunca rodou', tip: '' };
  if (run.status === 'published') return { k: 'ok', label: `publicado${when}`, tip };
  if (run.status === 'error') return { k: 'bad', label: `erro${when}`, tip };
  if (run.status === 'running') return { k: 'warn', label: `executando${when}`, tip };
  return { k: 'off', label: `${run.status}${when}`, tip };
}

/** Milliseconds as `231 ms` / `2.31 s` / `12.3 s`; a measurement, never a difference. */
export function fmtDur(ms: number | null | undefined): string {
  if (ms == null) return '';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const seconds = ms / 1000;
  // 2,31 s and not 2.3100000001: a decimal only where it informs.
  const text = seconds < 10 ? seconds.toFixed(2).replace(/\.?0+$/, '') : seconds.toFixed(1);
  return `${text} s`;
}

/** Local wall clock of a timestamp, `HH:MM:SS`. */
export function hhmmss(iso: string | null | undefined): string {
  if (!iso) return '';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '';
  return [date.getHours(), date.getMinutes(), date.getSeconds()]
    .map((part) => String(part).padStart(2, '0'))
    .join(':');
}

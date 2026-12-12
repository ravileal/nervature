import { useState } from 'react';
import type { FormEvent } from 'react';
import { Section } from '@ravileal/ui/components/Card';
import NoteBlock from '@ravileal/ui/components/NoteBlock';

import { TraceApiError, fetchFlameAgg, fetchTraceSpans, fetchTraceWide } from '../api';
import type { FlameAggNode, TraceSpansDoc, TraceWide } from '../api';
import { fmtDur } from '../format';
import {
  aggRows,
  capSpans,
  flameTree,
  isValidTraceId,
  waterfallRows,
} from '../traceSpans';
import type { FlameNode, SpanView } from '../traceSpans';

/** Render cap: past this the note says so instead of melting the page. */
const ROW_CAP = 200;

const WINDOWS = ['15m', '1h', '6h', '24h'] as const;

type Tab = 'waterfall' | 'flame' | 'agg';

type AggState =
  | { kind: 'idle' }
  | { kind: 'loading' }
  | { kind: 'error'; status: number | null; message: string }
  | { kind: 'ready'; root: FlameAggNode };

type LoadState =
  | { kind: 'idle' }
  | { kind: 'invalid' }
  | { kind: 'loading' }
  | { kind: 'error'; status: number | null; message: string }
  | { kind: 'ready'; doc: TraceSpansDoc; wide: TraceWide | null };

const msOf = (ns: number): number => ns / 1_000_000;

function attrsText(span: SpanView): string[] {
  if (!span.attributes) return [];
  return Object.entries(span.attributes).map(([key, value]) =>
    typeof value === 'string' ? `${key}: ${value}` : `${key}: ${JSON.stringify(value)}`,
  );
}

function SpanDetail({ span }: { span: SpanView }) {
  const lines = attrsText(span);
  return (
    <div className="hub-span-detail" data-testid="span-detail">
      <div className="hub-span-detail-head">
        <b>{span.service ? `${span.service} · ` : ''}{span.name}</b>
        <span>
          {span.span_id}
          {span.parent_span_id ? ` ← ${span.parent_span_id}` : ''} · {span.status} ·{' '}
          {fmtDur(msOf(span.duration_ns))}
        </span>
      </div>
      {lines.length ? (
        <div className="hub-span-attrs">
          {lines.map((line) => (
            <div key={line}>{line}</div>
          ))}
        </div>
      ) : (
        <div className="hub-span-attrs">sem atributos</div>
      )}
    </div>
  );
}

interface RowProps {
  span: SpanView;
  leftPct: number;
  widthPct: number;
  zero: boolean;
  indent: number;
  selected: boolean;
  onSelect: (span: SpanView) => void;
}

function SpanRow({ span, leftPct, widthPct, zero, indent, selected, onSelect }: RowProps) {
  return (
    <button
      type="button"
      className={`hub-span-row${selected ? ' hub-span-row-sel' : ''}`}
      onClick={() => onSelect(span)}
    >
      <span className="hub-span-label" style={{ paddingLeft: `${indent * 14}px` }}>
        {span.service ? `${span.service} · ` : ''}
        {span.name}
      </span>
      <span className="hub-span-track">
        {zero ? (
          <span className="hub-span-tick" style={{ left: `${leftPct}%` }} />
        ) : (
          <span
            className={`hub-span-bar${span.status === 'error' ? ' hub-span-bar-bad' : ''}`}
            style={{ left: `${leftPct}%`, width: `${Math.max(widthPct, 0.4)}%` }}
          />
        )}
      </span>
      <span className="hub-span-dur">{fmtDur(msOf(span.duration_ns))}</span>
    </button>
  );
}

function flameRows(nodes: FlameNode[], depth: number, out: { node: FlameNode; depth: number }[]): void {
  for (const node of nodes) {
    out.push({ node, depth });
    flameRows(node.children, depth + 1, out);
  }
}

/**
 * Spans by W3C trace id: the raw OTel view over `GET /trace/{id}/spans` (plus
 * the `/wide` summary), as a waterfall (bars over time) or a flame tree
 * (nested by parent). Nothing is fetched until an id is submitted.
 */
export default function SpanTraceView() {
  const [input, setInput] = useState('');
  const [tab, setTab] = useState<Tab>('waterfall');
  const [state, setState] = useState<LoadState>({ kind: 'idle' });
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [windowLabel, setWindowLabel] = useState<string>('1h');
  const [agg, setAgg] = useState<AggState>({ kind: 'idle' });
  const [aggSelected, setAggSelected] = useState<string | null>(null);

  const loadAgg = (win: string) => {
    setAgg({ kind: 'loading' });
    setAggSelected(null);
    fetchFlameAgg(win)
      .then((root) => setAgg({ kind: 'ready', root }))
      .catch((error: unknown) => {
        if (error instanceof TraceApiError) {
          setAgg({ kind: 'error', status: error.status, message: error.message });
        } else {
          setAgg({ kind: 'error', status: null, message: error instanceof Error ? error.message : String(error) });
        }
      });
  };

  const chooseTab = (next: Tab) => {
    setTab(next);
    if (next === 'agg' && agg.kind === 'idle') loadAgg(windowLabel);
  };

  const submit = (event: FormEvent) => {
    event.preventDefault();
    const id = input.trim();
    if (!isValidTraceId(id)) {
      setState({ kind: 'invalid' });
      return;
    }
    setState({ kind: 'loading' });
    setSelectedId(null);
    fetchTraceSpans(id)
      .then(async (doc) => {
        let wide: TraceWide | null = null;
        try {
          wide = await fetchTraceWide(id);
        } catch {
          wide = null;
        }
        setState({ kind: 'ready', doc, wide });
      })
      .catch((error: unknown) => {
        if (error instanceof TraceApiError) {
          setState({ kind: 'error', status: error.status, message: error.message });
        } else {
          setState({ kind: 'error', status: null, message: error instanceof Error ? error.message : String(error) });
        }
      });
  };

  const ready = state.kind === 'ready' ? state : null;
  const spans = ready ? ready.doc.spans : [];
  const capped = capSpans(spans, ROW_CAP);
  const selected = spans.find((s) => s.span_id === selectedId) ?? null;

  let body: React.ReactNode;
  if (tab === 'agg') {
    if (agg.kind === 'loading' || agg.kind === 'idle') {
      body = <div className="hub-empty-row">carregando flame agregada…</div>;
    } else if (agg.kind === 'error') {
      body = (
        <div className="hub-empty-row">
          {agg.status === 401
            ? '401 — token ausente ou inválido: configure o token mesh para ler spans'
            : `falha ao buscar a flame agregada: ${agg.message}`}
        </div>
      );
    } else if (agg.root.value_ns <= 0 || agg.root.count <= 0) {
      body = <div className="hub-empty-row">0 spans na janela de {windowLabel}</div>;
    } else {
      const rows = aggRows(agg.root);
      const shown = capSpans(rows, ROW_CAP);
      const byDepth = new Map<number, typeof shown.shown>();
      for (const row of shown.shown) {
        const bucket = byDepth.get(row.depth);
        if (bucket) bucket.push(row);
        else byDepth.set(row.depth, [row]);
      }
      const levels = [...byDepth.entries()]
        .sort((a, b) => a[0] - b[0])
        .map(([depth, levelRows]) => ({ depth, rows: levelRows }));
      body = (
        <div className="hub-agg" data-testid="agg-flame">
          {levels.map((level) => (
            <div className="hub-agg-strip" key={level.depth}>
              {level.rows.map((row) => {
                const key = row.path.join('/');
                return (
                  <button
                    type="button"
                    key={key}
                    className={`hub-agg-seg${aggSelected === key ? ' hub-agg-seg-sel' : ''}`}
                    style={{ width: `${Math.max(row.widthPct, 0.8)}%` }}
                    onClick={() => setAggSelected(key)}
                    title={`${row.node.name} · ${row.node.count} spans · ${fmtDur(row.node.value_ns / 1_000_000)}`}
                  >
                    <span className="hub-agg-seg-label">
                      {row.node.name} · {row.node.count}
                    </span>
                  </button>
                );
              })}
            </div>
          ))}
          {shown.hidden > 0 ? (
            <div className="hub-empty-row">mostrando {shown.shown.length} de {rows.length} nós</div>
          ) : null}
        </div>
      );
    }
  } else if (state.kind === 'idle') {
    body = <div className="hub-empty-row">informe um trace_id W3C (32 hex) para ver os spans da request</div>;
  } else if (state.kind === 'invalid') {
    body = <div className="hub-empty-row">trace_id inválido: esperado 32 hex minúsculo</div>;
  } else if (state.kind === 'loading') {
    body = <div className="hub-empty-row">carregando spans…</div>;
  } else if (state.kind === 'error') {
    body = (
      <div className="hub-empty-row">
        {state.status === 401
          ? '401 — token ausente ou inválido: configure o token mesh para ler spans'
          : `falha ao buscar spans: ${state.message}`}
      </div>
    );
  } else if (!spans.length) {
    body = (
      <div className="hub-empty-row">
        0 spans para este trace
        {state.doc.otel_enabled === false ? ' (o hub está sem tracing: otel desligado)' : ''}
      </div>
    );
  } else if (tab === 'waterfall') {
    body = (
      <div className="hub-span-list" data-testid="waterfall">
        {waterfallRows(capped.shown).map((row) => (
          <SpanRow
            key={row.span.span_id}
            span={row.span}
            leftPct={row.leftPct}
            widthPct={row.widthPct}
            zero={row.zero}
            indent={row.depth}
            selected={selectedId === row.span.span_id}
            onSelect={(s) => setSelectedId(s.span_id)}
          />
        ))}
      </div>
    );
  } else {
    const flat: { node: FlameNode; depth: number }[] = [];
    flameRows(flameTree(capped.shown), 0, flat);
    body = (
      <div className="hub-span-list" data-testid="flame">
        {flat.map(({ node, depth }) => (
          <SpanRow
            key={node.span.span_id}
            span={node.span}
            leftPct={node.offsetPct}
            widthPct={node.widthPct}
            zero={node.span.duration_ns <= 0}
            indent={depth}
            selected={selectedId === node.span.span_id}
            onSelect={(s) => setSelectedId(s.span_id)}
          />
        ))}
      </div>
    );
  }

  const capNote =
    capped.hidden > 0 || ready?.doc.truncated
      ? `mostrando ${capped.shown.length} de ${spans.length} spans${ready?.doc.truncated ? ' (o endpoint truncou a lista)' : ''}`
      : null;

  return (
    <Section title="Spans por trace_id" contentClassName="hub-flush">
      <form className="hub-span-head" onSubmit={submit}>
        <input
          className="hub-span-input"
          aria-label="trace_id W3C"
          placeholder="trace_id (32 hex)"
          value={input}
          onChange={(event) => setInput(event.target.value)}
          spellCheck={false}
        />
        <button type="submit" className="hub-span-go">buscar</button>
        <span className="hub-span-tabs" role="group" aria-label="visualização">
          <button
            type="button"
            aria-pressed={tab === 'waterfall'}
            className={tab === 'waterfall' ? 'hub-span-tab hub-span-tab-on' : 'hub-span-tab'}
            onClick={() => chooseTab('waterfall')}
          >
            Waterfall
          </button>
          <button
            type="button"
            aria-pressed={tab === 'flame'}
            className={tab === 'flame' ? 'hub-span-tab hub-span-tab-on' : 'hub-span-tab'}
            onClick={() => chooseTab('flame')}
          >
            Flame
          </button>
          <button
            type="button"
            aria-pressed={tab === 'agg'}
            className={tab === 'agg' ? 'hub-span-tab hub-span-tab-on' : 'hub-span-tab'}
            onClick={() => chooseTab('agg')}
          >
            Flame agregada
          </button>
          {tab === 'agg' ? (
            <select
              aria-label="janela da flame agregada"
              className="hub-span-window"
              value={windowLabel}
              onChange={(event) => {
                setWindowLabel(event.target.value);
                loadAgg(event.target.value);
              }}
            >
              {WINDOWS.map((win) => (
                <option key={win} value={win}>{win}</option>
              ))}
            </select>
          ) : null}
        </span>
        {ready?.wide ? (
          <span className="hub-stamp">
            wide: {ready.wide.span_count} spans · {fmtDur(ready.wide.duration_ms)} · {ready.wide.status}
          </span>
        ) : null}
      </form>

      {body}

      {tab !== 'agg' && capNote ? <NoteBlock className="hub-trace-notes">{capNote}</NoteBlock> : null}
      {tab === 'agg' && agg.kind === 'ready' && aggSelected ? (
        (() => {
          const row = aggRows(agg.root).find((r) => r.path.join('/') === aggSelected);
          return row ? (
            <div className="hub-span-detail" data-testid="agg-detail">
              <div className="hub-span-detail-head">
                <b>{row.node.name}</b>
                <span>
                  {row.node.count} spans · total {fmtDur(row.node.value_ns / 1_000_000)}
                </span>
              </div>
              <div className="hub-span-attrs">{row.path.join(' → ')}</div>
            </div>
          ) : null;
        })()
      ) : null}
      {tab !== 'agg' && selected ? <SpanDetail span={selected} /> : null}
    </Section>
  );
}

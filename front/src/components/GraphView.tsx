import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { PointerEvent as ReactPointerEvent } from 'react';

import { Section } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';

import type { Topic, Subscriber } from '../api';
import { fmtDur, rel, stateOf } from '../format';
import type { DetailNode } from './DetailSheet';

interface GraphViewProps {
  topics: Topic[];
  onSelectNode?: (node: DetailNode) => void;
}

type NodeKind = 'topic' | 'subscriber';

interface GraphNode {
  id: string;
  kind: NodeKind;
  title: string;
  subtitle: string;
  x: number;
  y: number;
  w: number;
  h: number;
  tone: 'ok' | 'warn' | 'bad' | 'off' | 'unk';
  badge: string;
  meta: string;
  topic: Topic;
  subscriber?: Subscriber;
}

interface Edge {
  id: string;
  from: string;
  to: string;
  tone: 'ok' | 'warn' | 'bad' | 'off' | 'unk';
}

type Transform = { tx: number; ty: number; scale: number };

const TOPIC_W = 240;
const TOPIC_H = 78;
const SUB_W = 240;
const SUB_H = 72;
const COL_GAP = 140;
const ROW_GAP = 16;
const GROUP_GAP = 28;
const PAD = 36;
const MIN_SCALE = 0.25;
const MAX_SCALE = 6;

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

function toneColor(tone: GraphNode['tone']): string {
  if (tone === 'ok') return 'var(--ui-success, #3fb950)';
  if (tone === 'bad') return 'var(--ui-danger, #f85149)';
  if (tone === 'warn') return 'var(--ui-warning, #d29922)';
  if (tone === 'off') return 'var(--ui-muted, #8b949e)';
  return 'var(--ui-muted, #8b949e)';
}

function toneFill(tone: GraphNode['tone']): string {
  if (tone === 'ok') return 'color-mix(in srgb, var(--ui-success, #3fb950) 12%, transparent)';
  if (tone === 'bad') return 'color-mix(in srgb, var(--ui-danger, #f85149) 12%, transparent)';
  if (tone === 'warn') return 'color-mix(in srgb, var(--ui-warning, #d29922) 14%, transparent)';
  if (tone === 'off') return 'color-mix(in srgb, var(--ui-muted, #8b949e) 8%, transparent)';
  return 'color-mix(in srgb, var(--ui-muted, #8b949e) 10%, transparent)';
}

function topicTone(topic: Topic): GraphNode['tone'] {
  const subs = Array.isArray(topic.subscribers) ? topic.subscribers : [];
  if (subs.length === 0) return 'unk';
  const states = subs.map((s) => stateOf(s).k);
  if (states.some((s) => s === 'bad')) return 'bad';
  if (states.some((s) => s === 'warn')) return 'warn';
  if (states.every((s) => s === 'off')) return 'off';
  if (states.some((s) => s === 'ok')) return 'ok';
  return 'unk';
}

function topicBadge(topic: Topic): string {
  const subs = Array.isArray(topic.subscribers) ? topic.subscribers : [];
  const counts = { ok: 0, warn: 0, bad: 0, off: 0, unk: 0 };
  subs.forEach((s) => {
    counts[stateOf(s).k] += 1;
  });
  const parts: string[] = [];
  if (counts.ok) parts.push(`${counts.ok} ok`);
  if (counts.warn) parts.push(`${counts.warn} queued`);
  if (counts.bad) parts.push(`${counts.bad} fail`);
  if (counts.off) parts.push(`${counts.off} off`);
  if (counts.unk) parts.push(`${counts.unk} unk`);
  return parts.length ? parts.join(' · ') : 'no subscribers';
}

function subscriberMeta(sub: Subscriber): string {
  const bits: string[] = [];
  if (sub.last?.updated_at) bits.push(`⏱ ${rel(sub.last.updated_at)}`);
  if (sub.probe && typeof sub.probe.ms === 'number') bits.push(`↔ ${fmtDur(sub.probe.ms)}`);
  if (!bits.length) bits.push(stateOf(sub).label);
  return bits.join('  ·  ');
}

function buildGraph(topics: Topic[]): { nodes: GraphNode[]; edges: Edge[]; width: number; height: number } {
  const nodes: GraphNode[] = [];
  const edges: Edge[] = [];
  let cursorY = PAD;

  topics.forEach((topic) => {
    const subs = Array.isArray(topic.subscribers) ? topic.subscribers : [];
    const blockH = Math.max(TOPIC_H, subs.length * SUB_H + Math.max(0, subs.length - 1) * ROW_GAP);
    const topicY = cursorY + (blockH - TOPIC_H) / 2;
    const topicId = `topic:${topic.id}`;

    nodes.push({
      id: topicId,
      kind: 'topic',
      title: topic.name,
      subtitle: `${topic.events} event${topic.events === 1 ? '' : 's'} · ${subs.length} sub${subs.length === 1 ? '' : 's'}`,
      x: PAD,
      y: topicY,
      w: TOPIC_W,
      h: TOPIC_H,
      tone: topicTone(topic),
      badge: topicBadge(topic),
      meta: topic.last_event_at ? `⏱ ${rel(topic.last_event_at)}` : '⏱ sem eventos',
      topic,
    });

    subs.forEach((sub, index) => {
      const subY = cursorY + index * (SUB_H + ROW_GAP);
      const subId = `sub:${topic.id}:${sub.id}`;
      const state = stateOf(sub);
      nodes.push({
        id: subId,
        kind: 'subscriber',
        title: sub.name,
        subtitle: sub.kind + (sub.target ? ` → ${sub.target}` : ''),
        x: PAD + TOPIC_W + COL_GAP,
        y: subY,
        w: SUB_W,
        h: SUB_H,
        tone: state.k,
        badge: state.label,
        meta: subscriberMeta(sub),
        topic,
        subscriber: sub,
      });
      edges.push({ id: `${topicId}->${subId}`, from: topicId, to: subId, tone: state.k });
    });

    cursorY += blockH + GROUP_GAP;
  });

  const width = PAD * 2 + TOPIC_W + COL_GAP + SUB_W;
  const height = Math.max(PAD * 2 + TOPIC_H, cursorY - GROUP_GAP + PAD);
  return { nodes, edges, width, height };
}

function edgePath(from: GraphNode, to: GraphNode): string {
  const x1 = from.x + from.w;
  const y1 = from.y + from.h / 2;
  // inset end so the arrow marker is not hidden behind the target node
  const x2 = to.x - 8;
  const y2 = to.y + to.h / 2;
  const dx = Math.max(40, (x2 - x1) * 0.45);
  return `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
}

function nodeDetail(node: GraphNode): DetailNode {
  if (node.kind === 'topic') {
    const topic = node.topic;
    const subs = Array.isArray(topic.subscribers) ? topic.subscribers : [];
    return {
      title: topic.name,
      kind: 'topic',
      rows: [
        { label: 'Eventos', value: String(topic.events), icon: '◈' },
        { label: 'Subscribers', value: String(subs.length), icon: '◎' },
        { label: 'Último evento', value: topic.last_event_at ? `${rel(topic.last_event_at)} (${topic.last_event_at})` : 'nunca', icon: '⏱' },
        { label: 'Status', value: node.badge, icon: '●' },
      ],
      note: topic.description ?? undefined,
    };
  }

  const sub = node.subscriber!;
  const state = stateOf(sub);
  const rows = [
    { label: 'Tipo', value: sub.kind, icon: '◈' },
    { label: 'Destino', value: sub.target ?? '—', icon: '↗' },
    { label: 'Ativo', value: sub.active ? 'sim' : 'não', icon: '●' },
    { label: 'Estado', value: state.label, icon: '◉' },
    { label: 'Última execução', value: sub.last?.updated_at ? `${rel(sub.last.updated_at)} (${sub.last.updated_at})` : 'nunca', icon: '⏱' },
    { label: 'Resultado', value: sub.last?.status ?? 'sem execução', icon: '▣' },
  ];
  if (sub.probe) {
    rows.push({ label: 'Probe', value: sub.probe.online ? 'online' : 'offline', icon: '◌' });
    rows.push({ label: 'Latência', value: sub.probe.ms != null ? fmtDur(sub.probe.ms) : '—', icon: '↔' });
    if (sub.probe.detail) rows.push({ label: 'Detalhe do probe', value: sub.probe.detail, icon: 'ℹ' });
  }
  if (sub.last?.error) rows.push({ label: 'Último erro', value: sub.last.error, icon: '⚠' });
  return {
    title: sub.name,
    kind: sub.kind,
    rows,
    note: sub.last?.error ?? undefined,
  };
}

function truncate(text: string, max: number): string {
  if (text.length <= max) return text;
  return `${text.slice(0, Math.max(0, max - 1))}…`;
}

export default function GraphView({ topics, onSelectNode }: GraphViewProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const pointersRef = useRef<Map<number, { x: number; y: number }>>(new Map());
  const dragRef = useRef<{ x: number; y: number; tx: number; ty: number } | null>(null);
  const pinchRef = useRef<{ dist: number; scale: number; tx: number; ty: number; cx: number; cy: number } | null>(null);
  const [transform, setTransform] = useState<Transform>({ tx: 0, ty: 0, scale: 1 });
  const transformRef = useRef(transform);
  transformRef.current = transform;
  const [dragging, setDragging] = useState(false);
  const pinchingRef = useRef(false);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [size, setSize] = useState({ w: 0, h: 0 });
  const sizeRef = useRef({ w: 0, h: 0 });

  useLayoutEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const update = () => {
      const r = el.getBoundingClientRect();
      const w = Math.max(1, Math.round(r.width));
      const h = Math.max(1, Math.round(r.height));
      sizeRef.current = { w, h };
      setSize((prev) => (prev.w === w && prev.h === h ? prev : { w, h }));
    };
    update();
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const graph = useMemo(() => buildGraph(Array.isArray(topics) ? topics : []), [topics]);
  const nodeById = useMemo(() => new Map(graph.nodes.map((n) => [n.id, n])), [graph.nodes]);

  const fit = useCallback(() => {
    const el = containerRef.current;
    if (!el) {
      setTransform({ tx: 0, ty: 0, scale: 1 });
      return;
    }
    const rect = el.getBoundingClientRect();
    const w = Math.max(1, Math.round(rect.width));
    const h = Math.max(1, Math.round(rect.height));
    sizeRef.current = { w, h };
    setSize((prev) => (prev.w === w && prev.h === h ? prev : { w, h }));
    const cw = Math.max(1, rect.width - 16);
    const ch = Math.max(1, rect.height - 16);
    const scale = clamp(Math.min(cw / Math.max(1, graph.width), ch / Math.max(1, graph.height), 1), MIN_SCALE, MAX_SCALE);
    const tx = (cw - graph.width * scale) / 2;
    const ty = (ch - graph.height * scale) / 2;
    setTransform({ tx, ty, scale });
  }, [graph.width, graph.height]);

  useLayoutEffect(() => {
    fit();
  }, [fit]);

  const reset = useCallback(() => {
    setTransform({ tx: 0, ty: 0, scale: 1 });
  }, []);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const onWheel = (event: WheelEvent) => {
      event.preventDefault();
      const rect = el.getBoundingClientRect();
      const px = event.clientX - rect.left;
      const py = event.clientY - rect.top;
      setTransform((prev) => {
        const factor = event.deltaY < 0 ? 1.1 : 0.9;
        const nextScale = clamp(prev.scale * factor, MIN_SCALE, MAX_SCALE);
        const ratio = nextScale / prev.scale;
        return {
          scale: nextScale,
          tx: px - (px - prev.tx) * ratio,
          ty: py - (py - prev.ty) * ratio,
        };
      });
    };
    el.addEventListener('wheel', onWheel, { passive: false });
    return () => el.removeEventListener('wheel', onWheel);
  }, []);

  // Touch pinch fallback for mobile browsers where pointer pinch is inconsistent.
  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    let pinch: { dist: number; scale: number; tx: number; ty: number; cx: number; cy: number } | null = null;
    const getDist = (t: TouchList) => Math.hypot(t[0].clientX - t[1].clientX, t[0].clientY - t[1].clientY) || 1;
    const getMid = (t: TouchList) => {
      const r = el.getBoundingClientRect();
      return { x: (t[0].clientX + t[1].clientX) / 2 - r.left, y: (t[0].clientY + t[1].clientY) / 2 - r.top };
    };
    const onStart = (e: TouchEvent) => {
      if (e.touches.length >= 2) {
        e.preventDefault();
        const m = getMid(e.touches);
        const d = getDist(e.touches);
        const cur = transformRef.current;
        pinch = { dist: d, scale: cur.scale, tx: cur.tx, ty: cur.ty, cx: m.x, cy: m.y };
      }
    };
    const onMove = (e: TouchEvent) => {
      if (e.touches.length >= 2) {
        e.preventDefault();
        const m = getMid(e.touches);
        const d = getDist(e.touches);
        if (!pinch) {
          const cur = transformRef.current;
          pinch = { dist: d, scale: cur.scale, tx: cur.tx, ty: cur.ty, cx: m.x, cy: m.y };
        }
        const nextScale = clamp(pinch.scale * (d / pinch.dist), MIN_SCALE, MAX_SCALE);
        const ratio = nextScale / pinch.scale;
        setTransform({ scale: nextScale, tx: m.x - (pinch.cx - pinch.tx) * ratio, ty: m.y - (pinch.cy - pinch.ty) * ratio });
      }
    };
    const onEnd = (e: TouchEvent) => {
      if (e.touches.length < 2) pinch = null;
    };
    el.addEventListener('touchstart', onStart, { passive: false });
    el.addEventListener('touchmove', onMove, { passive: false });
    el.addEventListener('touchend', onEnd, { passive: false });
    el.addEventListener('touchcancel', onEnd, { passive: false });
    return () => {
      el.removeEventListener('touchstart', onStart);
      el.removeEventListener('touchmove', onMove);
      el.removeEventListener('touchend', onEnd);
      el.removeEventListener('touchcancel', onEnd);
    };
  }, []);

  const onPointerDown = useCallback((event: ReactPointerEvent<HTMLDivElement>) => {
    if (event.button !== 0) return;
    const target = event.target as HTMLElement | null;
    const onNode = !!target?.closest('[data-graph-node="true"]');
    pointersRef.current.set(event.pointerId, { x: event.clientX, y: event.clientY });
    (event.currentTarget as HTMLDivElement).setPointerCapture?.(event.pointerId);
    const pts = [...pointersRef.current.values()];
    if (pts.length >= 2) {
      const [a, b] = pts;
      const dx = a.x - b.x;
      const dy = a.y - b.y;
      const dist = Math.hypot(dx, dy) || 1;
      const el = containerRef.current;
      const rect = el?.getBoundingClientRect();
      const cx = rect ? (a.x + b.x) / 2 - rect.left : (a.x + b.x) / 2;
      const cy = rect ? (a.y + b.y) / 2 - rect.top : (a.y + b.y) / 2;
      pinchRef.current = { dist, scale: transform.scale, tx: transform.tx, ty: transform.ty, cx, cy };
      dragRef.current = null;
      pinchingRef.current = true;
      setDragging(true);
      return;
    }
    if (onNode) {
      // Keep pointer tracked so a second finger can start pinch, but don't drag the canvas.
      dragRef.current = null;
      return;
    }
    dragRef.current = { x: event.clientX, y: event.clientY, tx: transform.tx, ty: transform.ty };
    setDragging(true);
  }, [transform.tx, transform.ty, transform.scale]);

  const onPointerMove = useCallback((event: ReactPointerEvent<HTMLDivElement>) => {
    if (!pointersRef.current.has(event.pointerId)) return;
    pointersRef.current.set(event.pointerId, { x: event.clientX, y: event.clientY });
    const pts = [...pointersRef.current.values()];
    if (pts.length >= 2) {
      const [a, b] = pts;
      const dx = a.x - b.x;
      const dy = a.y - b.y;
      const dist = Math.hypot(dx, dy) || 1;
      if (!pinchRef.current) {
        const el = containerRef.current;
        const rect = el?.getBoundingClientRect();
        const cx = rect ? (a.x + b.x) / 2 - rect.left : (a.x + b.x) / 2;
        const cy = rect ? (a.y + b.y) / 2 - rect.top : (a.y + b.y) / 2;
        const cur = transformRef.current;
        pinchRef.current = { dist, scale: cur.scale, tx: cur.tx, ty: cur.ty, cx, cy };
      }
      const pinch = pinchRef.current;
      const nextScale = clamp(pinch.scale * (dist / pinch.dist), MIN_SCALE, MAX_SCALE);
      const ratio = nextScale / pinch.scale;
      pinchingRef.current = true;
      setTransform({
        scale: nextScale,
        tx: pinch.cx - (pinch.cx - pinch.tx) * ratio,
        ty: pinch.cy - (pinch.cy - pinch.ty) * ratio,
      });
      return;
    }
    const drag = dragRef.current;
    if (!drag) return;
    setTransform((prev) => ({
      ...prev,
      tx: drag.tx + (event.clientX - drag.x),
      ty: drag.ty + (event.clientY - drag.y),
    }));
  }, []);

  const endDrag = useCallback((event: ReactPointerEvent<HTMLDivElement>) => {
    pointersRef.current.delete(event.pointerId);
    if ((event.currentTarget as HTMLDivElement).hasPointerCapture?.(event.pointerId)) {
      (event.currentTarget as HTMLDivElement).releasePointerCapture(event.pointerId);
    }
    const pts = [...pointersRef.current.values()];
    if (pts.length >= 2) {
      const [a, b] = pts;
      const dx = a.x - b.x;
      const dy = a.y - b.y;
      const dist = Math.hypot(dx, dy) || 1;
      const el = containerRef.current;
      const rect = el?.getBoundingClientRect();
      const cx = rect ? (a.x + b.x) / 2 - rect.left : (a.x + b.x) / 2;
      const cy = rect ? (a.y + b.y) / 2 - rect.top : (a.y + b.y) / 2;
      pinchRef.current = { dist, scale: transform.scale, tx: transform.tx, ty: transform.ty, cx, cy };
      dragRef.current = null;
      return;
    }
    if (pts.length === 1) {
      const [p] = pts;
      pinchRef.current = null;
      dragRef.current = { x: p.x, y: p.y, tx: transform.tx, ty: transform.ty };
      setDragging(true);
      return;
    }
    pinchRef.current = null;
    dragRef.current = null;
    setDragging(false);
    window.setTimeout(() => { pinchingRef.current = false; }, 0);
  }, [transform.tx, transform.ty, transform.scale]);

  const onNodeClick = useCallback((node: GraphNode) => {
    if (pinchingRef.current) { pinchingRef.current = false; return; }
    setSelectedId(node.id);
    onSelectNode?.(nodeDetail(node));
  }, [onSelectNode]);

  const onNodeKeyDown = useCallback((event: React.KeyboardEvent<SVGGElement>, node: GraphNode) => {
    if (event.key === 'Enter' || event.key === ' ') {
      event.preventDefault();
      onNodeClick(node);
    }
  }, [onNodeClick]);

  const stats = useMemo(() => {
    const subs = graph.nodes.filter((n) => n.kind === 'subscriber').length;
    return { topics: topics.length, subscribers: subs };
  }, [graph.nodes, topics.length]);

  if (!topics.length) {
    return (
      <Section title="Topology" contentClassName="hub-flush">
        <EmptyState title="no topics yet" description="topics and their subscribers will appear here once the hub receives events." />
      </Section>
    );
  }

  return (
    <Section title="Topology" contentClassName="hub-flush">
      <div className="hub-graph">
        <div className="hub-graph-toolbar">
          <div className="hub-graph-toolbar-left">
            <span className="hub-graph-note">{`${stats.topics} topic${stats.topics === 1 ? '' : 's'} · ${stats.subscribers} subscriber${stats.subscribers === 1 ? '' : 's'}`}</span>
            <span className="hub-graph-legend" aria-label="legend">
              <span className="hub-graph-legend-item"><i className="hub-graph-dot" data-tone="ok" />ok</span>
              <span className="hub-graph-legend-item"><i className="hub-graph-dot" data-tone="warn" />queued</span>
              <span className="hub-graph-legend-item"><i className="hub-graph-dot" data-tone="bad" />failed/offline</span>
              <span className="hub-graph-legend-item"><i className="hub-graph-dot" data-tone="off" />disabled</span>
            </span>
          </div>
          <div className="hub-graph-toolbar-right">
            <button type="button" className="hub-graph-btn" onClick={fit} aria-label="Fit graph">fit</button>
            <button type="button" className="hub-graph-btn" onClick={reset} aria-label="Reset graph zoom">reset</button>
            <span className="hub-graph-zoom" aria-label="zoom">{`${Math.round(transform.scale * 100)}%`}</span>
          </div>
        </div>

        <div
          ref={containerRef}
          className={`hub-graph-viewport${dragging ? ' is-dragging' : ''}`}
          onPointerDown={onPointerDown}
          onPointerMove={onPointerMove}
          onPointerUp={endDrag}
          onPointerLeave={endDrag}
          onPointerCancel={endDrag}
          data-testid="graph-viewport"
        >
          <svg
            className="hub-graph-svg"
            width="100%"
            height="100%"
            viewBox={`${-transform.tx / transform.scale} ${-transform.ty / transform.scale} ${((size.w || sizeRef.current.w) || Math.max(graph.width, 320)) / transform.scale} ${((size.h || sizeRef.current.h) || Math.max(graph.height, 180)) / transform.scale}`}
            role="img"
            aria-label="Topics and subscribers graph"
          >
            <defs>
              <marker id="hub-graph-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--ui-border-strong, #6e7681)" />
              </marker>
              <marker id="hub-graph-arrow-active" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--ui-accent, #58a6ff)" />
              </marker>
            </defs>

            <g className="hub-graph-edges">
              {graph.edges.map((edge) => {
                const from = nodeById.get(edge.from);
                const to = nodeById.get(edge.to);
                if (!from || !to) return null;
                const active = selectedId === edge.from || selectedId === edge.to;
                return (
                  <path
                    key={edge.id}
                    d={edgePath(from, to)}
                    className={`hub-graph-edge${active ? ' is-active' : ''}`}
                    fill="none"
                    markerEnd={active ? 'url(#hub-graph-arrow-active)' : 'url(#hub-graph-arrow)'}
                    style={{ stroke: active ? 'var(--ui-accent, #58a6ff)' : toneColor(edge.tone) }}
                    data-testid="graph-edge"
                  />
                );
              })}
            </g>

            <g className="hub-graph-nodes">
              {graph.nodes.map((node) => {
                const selected = selectedId === node.id;
                const color = toneColor(node.tone);
                const fill = toneFill(node.tone);
                return (
                  <g
                    key={node.id}
                    data-graph-node="true"
                    data-node-kind={node.kind}
                    data-node-id={node.id}
                    className={`hub-graph-node tone-${node.tone}${selected ? ' is-selected' : ''}`}
                    transform={`translate(${node.x}, ${node.y})`}
                    onClick={() => onNodeClick(node)}
                    onKeyDown={(event) => onNodeKeyDown(event, node)}
                    tabIndex={0}
                    role="button"
                    aria-label={`${node.kind} ${node.title}`}
                    aria-pressed={selected}
                  >
                    <rect
                      x={0}
                      y={0}
                      width={node.w}
                      height={node.h}
                      rx={12}
                      ry={12}
                      fill={fill}
                      stroke={selected ? 'var(--ui-accent, #58a6ff)' : color}
                      strokeWidth={selected ? 2 : 1.25}
                    />
                    <text x={14} y={22} className="hub-graph-node-kind">{node.kind}</text>
                    <text x={14} y={42} className="hub-graph-node-title">{truncate(node.title, 24)}</text>
                    <text x={14} y={60} className="hub-graph-node-meta">{truncate(node.meta, 34)}</text>
                    <title>{`${node.title}\n${node.subtitle}\n${node.badge}`}</title>
                  </g>
                );
              })}
            </g>
          </svg>
        </div>
      </div>
    </Section>
  );
}

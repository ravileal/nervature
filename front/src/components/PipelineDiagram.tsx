import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { PointerEvent as ReactPointerEvent } from 'react';

import { Section } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';
import type { Tone } from '@ravileal/ui';

import type { Pipeline, PipelineRun, PipelineRunDetail, PipelineStage, PipelineStep } from '../api';

export interface PipelineDiagramProps {
  pipeline?: Pipeline | null;
  run?: PipelineRun | PipelineRunDetail | null;
  steps?: PipelineStep[] | null;
  error?: string | null;
  loading?: boolean;
  selectedStage?: string | null;
  onSelectStage?: (name: string) => void;
}

type RunStepSource = PipelineStep & { ms?: number | null; duration_ms?: number | null; durationMs?: number | null };

type NodePos = { x: number; y: number; w: number; h: number };

type Transform = { tx: number; ty: number; scale: number };

const NODE_W = 220;
const NODE_H = 84;
const GAP_X = 48;
const GAP_Y = 88;
const PAD = 32;
const MIN_SCALE = 0.35;
const MAX_SCALE = 6;

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

function runTone(status: string): Tone {
  const s = String(status || '').toLowerCase();
  if (s === 'succeeded' || s === 'success' || s === 'completed' || s === 'ok') return 'success';
  if (s === 'failed' || s === 'error' || s === 'cancelled') return 'danger';
  if (s === 'running' || s === 'pending' || s === 'queued' || s === 'waiting') return 'warning';
  return 'neutral';
}

function statusColor(status: string, hasExecution: boolean): string {
  if (!hasExecution) return 'var(--ui-muted, #8b949e)';
  const s = String(status || '').toLowerCase();
  if (s === 'succeeded' || s === 'success' || s === 'completed' || s === 'ok') return 'var(--ui-success, #3fb950)';
  if (s === 'failed' || s === 'error' || s === 'cancelled') return 'var(--ui-danger, #f85149)';
  if (s === 'running') return 'var(--ui-warning, #d29922)';
  if (s === 'waiting') return 'var(--ui-info, #58a6ff)';
  if (s === 'pending' || s === 'queued') return 'var(--ui-warning, #d29922)';
  return 'var(--ui-muted, #8b949e)';
}

function statusFill(status: string, hasExecution: boolean): string {
  if (!hasExecution) return 'color-mix(in srgb, var(--ui-muted, #8b949e) 10%, transparent)';
  const s = String(status || '').toLowerCase();
  if (s === 'succeeded' || s === 'success' || s === 'completed' || s === 'ok') return 'color-mix(in srgb, var(--ui-success, #3fb950) 12%, transparent)';
  if (s === 'failed' || s === 'error' || s === 'cancelled') return 'color-mix(in srgb, var(--ui-danger, #f85149) 12%, transparent)';
  if (s === 'running') return 'color-mix(in srgb, var(--ui-warning, #d29922) 14%, transparent)';
  if (s === 'waiting') return 'color-mix(in srgb, var(--ui-info, #58a6ff) 12%, transparent)';
  if (s === 'pending' || s === 'queued') return 'color-mix(in srgb, var(--ui-warning, #d29922) 10%, transparent)';
  return 'color-mix(in srgb, var(--ui-muted, #8b949e) 10%, transparent)';
}

function unwrapSteps(run: PipelineRun | PipelineRunDetail | null | undefined): PipelineStep[] {
  if (!run) return [];
  const anyRun = run as { steps?: unknown; run?: unknown };
  if (Array.isArray(anyRun.steps)) return anyRun.steps as PipelineStep[];
  if (anyRun.run && typeof anyRun.run === 'object') {
    const nested = (anyRun.run as { steps?: unknown }).steps;
    if (Array.isArray(nested)) return nested as PipelineStep[];
  }
  return [];
}

function stepFor(steps: PipelineStep[], name: string): PipelineStep | undefined {
  return steps.find((step) => step.name === name);
}

function stepMs(step: PipelineStep | undefined): number | null {
  if (!step) return null;
  const rich = step as RunStepSource;
  if (typeof rich.ms === 'number') return rich.ms;
  if (typeof rich.duration_ms === 'number') return rich.duration_ms;
  if (typeof rich.durationMs === 'number') return rich.durationMs;
  if (step.started_at && step.finished_at) {
    const diff = Date.parse(step.finished_at) - Date.parse(step.started_at);
    if (!Number.isNaN(diff)) return diff;
  }
  const attempts = Array.isArray(step.attempts) ? step.attempts : [];
  if (attempts.length) {
    const last = attempts[attempts.length - 1];
    if (typeof last.ms === 'number') return last.ms;
    const sum = attempts.reduce((acc, attempt) => acc + (typeof attempt.ms === 'number' ? attempt.ms : 0), 0);
    if (sum > 0) return sum;
  }
  return null;
}

function depsOf(stage: PipelineStage, index: number, stages: PipelineStage[]): string[] {
  // Match engine semantics: non-empty depends_on is authoritative; empty/absent means sequential default.
  if (Array.isArray(stage.depends_on) && stage.depends_on.length > 0) return stage.depends_on;
  if (index > 0 && stages[index - 1]) return [stages[index - 1].name];
  return [];
}

function levelsOf(stages: PipelineStage[]): PipelineStage[][] {
  if (stages.length === 0) return [];
  const byName = new Map(stages.map((stage) => [stage.name, stage]));
  const memo = new Map<string, number>();
  const visiting = new Set<string>();

  const levelOf = (name: string): number => {
    if (memo.has(name)) return memo.get(name) as number;
    const stage = byName.get(name);
    if (!stage) return 0;
    const index = stages.indexOf(stage);
    const deps = depsOf(stage, index, stages).filter((dep) => byName.has(dep));
    if (deps.length === 0) {
      memo.set(name, 0);
      return 0;
    }
    if (visiting.has(name)) {
      memo.set(name, 0);
      return 0;
    }
    visiting.add(name);
    const level = 1 + Math.max(...deps.map((dep) => levelOf(dep)), 0);
    visiting.delete(name);
    memo.set(name, level);
    return level;
  };

  const groups = new Map<number, PipelineStage[]>();
  stages.forEach((stage) => {
    const level = levelOf(stage.name);
    if (!groups.has(level)) groups.set(level, []);
    groups.get(level)!.push(stage);
  });

  const maxLevel = Math.max(...Array.from(groups.keys()), 0);
  const result: PipelineStage[][] = [];
  for (let level = 0; level <= maxLevel; level += 1) {
    const group = groups.get(level);
    if (group && group.length) result.push(group);
  }
  result.forEach((group) => {
    group.sort((a, b) => stages.indexOf(a) - stages.indexOf(b));
  });
  return result;
}

function formatMs(ms: number | null): string {
  if (ms == null) return '—';
  return `${ms} ms`;
}

function displayStatus(status: string, hasExecution: boolean): string {
  if (!hasExecution) return 'sem execução';
  return status || 'pending';
}

function edgePath(from: NodePos, to: NodePos): string {
  const x1 = from.x + from.w / 2;
  const y1 = from.y + from.h;
  const x2 = to.x + to.w / 2;
  // inset end so the arrow marker is not hidden behind the target node
  const y2 = to.y - 8;
  const dy = Math.max(28, (y2 - y1) * 0.45);
  return `M ${x1} ${y1} C ${x1} ${y1 + dy}, ${x2} ${y2 - dy}, ${x2} ${y2}`;
}

function computeLayout(levels: PipelineStage[][]): { positions: Map<string, NodePos>; width: number; height: number } {
  const positions = new Map<string, NodePos>();
  const maxCols = Math.max(1, ...levels.map((l) => l.length));
  const totalW = PAD * 2 + maxCols * NODE_W + (maxCols - 1) * GAP_X;
  levels.forEach((level, levelIndex) => {
    const levelW = level.length * NODE_W + (level.length - 1) * GAP_X;
    const offsetX = (totalW - PAD * 2 - levelW) / 2;
    level.forEach((stage, colIndex) => {
      positions.set(stage.name, {
        x: PAD + offsetX + colIndex * (NODE_W + GAP_X),
        y: PAD + levelIndex * (NODE_H + GAP_Y),
        w: NODE_W,
        h: NODE_H,
      });
    });
  });
  const height = PAD * 2 + levels.length * NODE_H + Math.max(0, levels.length - 1) * GAP_Y;
  return { positions, width: totalW, height };
}

export default function PipelineDiagram(props: PipelineDiagramProps) {
  const { pipeline, run, steps: stepsProp, error, loading, selectedStage, onSelectStage } = props;
  const stages = Array.isArray(pipeline?.stages) ? pipeline!.stages : [];
  const containerRef = useRef<HTMLDivElement | null>(null);
  const pointersRef = useRef<Map<number, { x: number; y: number }>>(new Map());
  const dragRef = useRef<{ x: number; y: number; tx: number; ty: number } | null>(null);
  const pinchRef = useRef<{ dist: number; scale: number; tx: number; ty: number; cx: number; cy: number } | null>(null);
  const [transform, setTransform] = useState<Transform>({ tx: 0, ty: 0, scale: 1 });
  const transformRef = useRef(transform);
  transformRef.current = transform;
  const [dragging, setDragging] = useState(false);
  const pinchingRef = useRef(false);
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

  const steps = useMemo(() => (Array.isArray(stepsProp) ? stepsProp : unwrapSteps(run)), [stepsProp, run]);
  const hasExecution = steps.length > 0;
  const levels = useMemo(() => levelsOf(stages), [stages]);
  const layout = useMemo(() => computeLayout(levels), [levels]);
  const byName = useMemo(() => new Map(stages.map((stage) => [stage.name, stage])), [stages]);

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
    const scale = clamp(Math.min(cw / Math.max(1, layout.width), ch / Math.max(1, layout.height), 1), MIN_SCALE, MAX_SCALE);
    const tx = (cw - layout.width * scale) / 2;
    const ty = (ch - layout.height * scale) / 2;
    setTransform({ tx, ty, scale });
  }, [layout.width, layout.height]);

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
    const onNode = !!target?.closest('[data-diagram-node="true"]');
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
      // still pinching with remaining pointers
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

  if (loading) {
    return (
      <Section title="Pipeline diagram" contentClassName="hub-flush">
        <div className="hub-empty-row">loading pipeline…</div>
      </Section>
    );
  }

  if (error) {
    return (
      <Section title="Pipeline diagram" contentClassName="hub-flush">
        <div className="hub-empty-row">{`pipeline unavailable: ${error}`}</div>
      </Section>
    );
  }

  if (!pipeline || stages.length === 0) {
    return (
      <Section title="Pipeline diagram" contentClassName="hub-flush">
        <EmptyState title="no stages declared" description="declare stages in the pipeline config and they show up here" />
        <div className="hub-empty-row">no stages</div>
      </Section>
    );
  }

  const edges: Array<{ from: string; to: string }> = [];
  stages.forEach((stage, index) => {
    const deps = depsOf(stage, index, stages).filter((dep) => byName.has(dep));
    deps.forEach((dep) => edges.push({ from: dep, to: stage.name }));
  });

  return (
    <Section title="Pipeline diagram" contentClassName="hub-flush">
      <div className="hub-pipeline-diagram hub-diagram">
        <div className="hub-diagram-toolbar">
          <div className="hub-diagram-toolbar-left">
            {!hasExecution ? (
              <span className="hub-diagram-note" role="status">sem execução selecionada</span>
            ) : (
              <span className="hub-diagram-note hub-diagram-note--muted">{`run: ${String((run as PipelineRun | undefined)?.id ?? (run as PipelineRunDetail | undefined)?.run?.id ?? 'selecionada')}`}</span>
            )}
          </div>
          <div className="hub-diagram-toolbar-right">
            <button type="button" className="hub-diagram-btn" onClick={fit} aria-label="Ajustar diagrama">fit</button>
            <button type="button" className="hub-diagram-btn" onClick={reset} aria-label="Resetar zoom">reset</button>
            <span className="hub-diagram-zoom" aria-label="zoom">{`${Math.round(transform.scale * 100)}%`}</span>
          </div>
        </div>

        <div
          ref={containerRef}
          className={`hub-diagram-viewport${dragging ? ' is-dragging' : ''}`}
          onPointerDown={onPointerDown}
          onPointerMove={onPointerMove}
          onPointerUp={endDrag}
          onPointerLeave={endDrag}
          onPointerCancel={endDrag}
        >
          <svg
            className="hub-diagram-svg"
            width="100%"
            height="100%"
            viewBox={`${-transform.tx / transform.scale} ${-transform.ty / transform.scale} ${((size.w || sizeRef.current.w) || Math.max(layout.width, 320)) / transform.scale} ${((size.h || sizeRef.current.h) || Math.max(layout.height, 180)) / transform.scale}`}
            role="img"
            aria-label="Pipeline diagram"
          >
            <defs>
              <marker id="hub-diagram-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--ui-border-strong, #6e7681)" />
              </marker>
              <marker id="hub-diagram-arrow-active" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--ui-accent, #58a6ff)" />
              </marker>
            </defs>

            <g className="hub-diagram-edges">
              {edges.map((edge) => {
                const from = layout.positions.get(edge.from);
                const to = layout.positions.get(edge.to);
                if (!from || !to) return null;
                const active = selectedStage === edge.to || selectedStage === edge.from;
                return (
                  <path
                    key={`${edge.from}-${edge.to}`}
                    d={edgePath(from, to)}
                    className={`hub-diagram-edge${active ? ' is-active' : ''}`}
                    markerEnd={active ? 'url(#hub-diagram-arrow-active)' : 'url(#hub-diagram-arrow)'}
                    fill="none"
                  />
                );
              })}
            </g>

            <g className="hub-diagram-nodes">
              {stages.map((stage, index) => {
                const pos = layout.positions.get(stage.name);
                if (!pos) return null;
                const step = stepFor(steps, stage.name);
                const rawStatus = step?.status ?? 'pending';
                const ms = stepMs(step);
                const selected = selectedStage === stage.name;
                const tone = hasExecution ? runTone(rawStatus) : 'neutral';
                const color = statusColor(rawStatus, hasExecution);
                const fill = statusFill(rawStatus, hasExecution);
                const label = displayStatus(rawStatus, hasExecution);
                const deps = depsOf(stage, index, stages).filter((dep) => byName.has(dep));
                const title = [stage.name, stage.description || null, `status: ${label}`, `duration: ${formatMs(hasExecution ? ms : null)}`, deps.length ? `depends on: ${deps.join(', ')}` : null]
                  .filter(Boolean)
                  .join('\n');

                return (
                  <g
                    key={stage.name}
                    className={`hub-pipeline-node hub-diagram-node${selected ? ' is-selected' : ''}${hasExecution ? '' : ' is-idle'}`}
                    data-diagram-node="true"
                    transform={`translate(${pos.x}, ${pos.y})`}
                    onClick={onSelectStage ? () => { if (pinchingRef.current) { pinchingRef.current = false; return; } onSelectStage(stage.name); } : undefined}
                    onKeyDown={onSelectStage ? (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onSelectStage(stage.name); } } : undefined}
                    role={onSelectStage ? 'button' : undefined}
                    tabIndex={onSelectStage ? 0 : undefined}
                    aria-label={`${stage.name} ${label}`}
                    aria-pressed={onSelectStage ? selected : undefined}
                    style={{ cursor: onSelectStage ? 'pointer' : 'default' }}
                  >
                    <title>{title}</title>
                    <rect
                      x={0}
                      y={0}
                      width={pos.w}
                      height={pos.h}
                      rx={12}
                      ry={12}
                      fill={fill}
                      stroke={selected ? 'var(--ui-accent, #58a6ff)' : color}
                      strokeWidth={selected ? 2.5 : 1.5}
                      className="hub-diagram-node-rect"
                    />
                    <circle cx={16} cy={20} r={5} fill={color} className="hub-diagram-node-dot" />
                    <text x={28} y={24} className="hub-diagram-node-name" fill="var(--ui-fg, #e6edf3)">
                      {stage.name}
                    </text>
                    <foreignObject x={10} y={34} width={pos.w - 20} height={24}>
                      <div className="hub-diagram-node-meta">
                        <span className={`hub-diagram-status hub-diagram-status--${tone}`} style={{ color }}>
                          {label}
                        </span>
                        <span className="hub-diagram-duration">{formatMs(hasExecution ? ms : null)}</span>
                      </div>
                    </foreignObject>
                    {stage.description ? (
                      <text x={14} y={72} className="hub-diagram-node-desc" fill="var(--ui-muted, #8b949e)">
                        {stage.description.length > 28 ? `${stage.description.slice(0, 27)}…` : stage.description}
                      </text>
                    ) : null}
                  </g>
                );
              })}
            </g>
          </svg>
        </div>

        <div className="hub-diagram-legend" aria-label="Status legend">
          {[
            { key: 'succeeded', label: 'succeeded' },
            { key: 'failed', label: 'failed' },
            { key: 'running', label: 'running' },
            { key: 'waiting', label: 'waiting' },
            { key: 'pending', label: 'pending' },
          ].map((item) => (
            <span key={item.key} className="hub-diagram-legend-item">
              <span className="hub-diagram-legend-dot" style={{ background: statusColor(item.key, true) }} />
              <span>{item.label}</span>
            </span>
          ))}
          {!hasExecution ? <span className="hub-diagram-legend-item hub-diagram-legend-item--muted">(sem execução selecionada)</span> : null}
        </div>
      </div>
    </Section>
  );
}

export { PipelineDiagram };

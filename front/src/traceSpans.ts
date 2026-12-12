// Pure layout logic for the span waterfall/flame view (`GET /trace/{id}/spans`).
//
// Shapes mirror `span_json` in `src/api.rs` field by field. Everything here is
// deterministic and framework-free so the tests can pin the geometry without a
// browser: window fractions, tree nesting, the render cap.

export interface SpanView {
  span_id: string;
  parent_span_id: string | null;
  name: string;
  start_ns: number;
  duration_ns: number;
  status: string;
  attributes: Record<string, unknown> | null;
  service: string;
  created_at: string;
}

/** Backend span doc (`GET /trace/{trace_id}/spans`). */
export interface TraceSpansDoc {
  trace_id: string;
  label?: string;
  otel_enabled?: boolean;
  spans: SpanView[];
  truncated?: boolean;
}

/** W3C trace id as the hub validates it: 32 lower hex, not all zero. */
export function isValidTraceId(value: string): boolean {
  const v = value.trim();
  return /^[0-9a-f]{32}$/.test(v) && /[1-9a-f]/.test(v);
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value != null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

/** One backend span row, or null when it cannot be a span at all. */
export function normalizeSpan(raw: unknown): SpanView | null {
  const obj = asRecord(raw);
  if (!obj || typeof obj.span_id !== 'string' || obj.span_id === '') return null;
  const num = (v: unknown): number => (typeof v === 'number' && Number.isFinite(v) ? v : 0);
  const str = (v: unknown): string => (typeof v === 'string' ? v : '');
  return {
    span_id: obj.span_id,
    parent_span_id: typeof obj.parent_span_id === 'string' ? obj.parent_span_id : null,
    name: str(obj.name) || '(sem nome)',
    start_ns: num(obj.start_ns),
    duration_ns: Math.max(0, num(obj.duration_ns)),
    status: str(obj.status) || 'ok',
    attributes: asRecord(obj.attributes),
    service: str(obj.service),
    created_at: str(obj.created_at),
  };
}

/** Normalises a whole spans doc; rows that are not spans are dropped. */
export function normalizeSpansDoc(raw: unknown): TraceSpansDoc {
  const obj = asRecord(raw);
  const rows = Array.isArray(obj?.spans) ? obj.spans : [];
  return {
    trace_id: typeof obj?.trace_id === 'string' ? obj.trace_id : '',
    label: typeof obj?.label === 'string' ? obj.label : undefined,
    otel_enabled: obj?.otel_enabled === true,
    spans: rows
      .map((row) => normalizeSpan(row))
      .filter((row): row is SpanView => row != null),
    truncated: obj?.truncated === true,
  };
}

export interface TraceWindow {
  start: number;
  total: number;
}

/** The window every fraction is measured against: first start to last end. */
export function traceWindow(spans: SpanView[]): TraceWindow {
  if (!spans.length) return { start: 0, total: 1 };
  const start = Math.min(...spans.map((s) => s.start_ns));
  const end = Math.max(...spans.map((s) => s.start_ns + s.duration_ns));
  return { start, total: Math.max(1, end - start) };
}

export interface WaterfallRow {
  span: SpanView;
  depth: number;
  leftPct: number;
  widthPct: number;
  zero: boolean;
}

/** Depth by parent chain; a missing or cyclic parent counts as a root. */
function depthOf(span: SpanView, byId: Map<string, SpanView>): number {
  let depth = 0;
  let current: SpanView | undefined = span;
  const seen = new Set<string>();
  while (current?.parent_span_id && byId.has(current.parent_span_id)) {
    if (seen.has(current.parent_span_id)) break;
    seen.add(current.parent_span_id);
    depth += 1;
    current = byId.get(current.parent_span_id);
  }
  return depth;
}

/** Rows ordered by start (longer first on ties), with bar geometry in %. */
export function waterfallRows(spans: SpanView[]): WaterfallRow[] {
  const { start, total } = traceWindow(spans);
  const byId = new Map(spans.map((s) => [s.span_id, s]));
  return [...spans]
    .sort((a, b) => a.start_ns - b.start_ns || b.duration_ns - a.duration_ns)
    .map((span) => ({
      span,
      depth: depthOf(span, byId),
      leftPct: ((span.start_ns - start) / total) * 100,
      widthPct: (span.duration_ns / total) * 100,
      zero: span.duration_ns <= 0,
    }));
}

export interface FlameNode {
  span: SpanView;
  offsetPct: number;
  widthPct: number;
  children: FlameNode[];
}

/**
 * The flame tree: children nested under `parent_span_id`, roots first by
 * start. A span whose parent is absent becomes a root, so a partial trace
 * still renders instead of dropping rows.
 */
export function flameTree(spans: SpanView[]): FlameNode[] {
  const { start, total } = traceWindow(spans);
  const byId = new Map<string, FlameNode>();
  for (const span of spans) {
    byId.set(span.span_id, {
      span,
      offsetPct: ((span.start_ns - start) / total) * 100,
      widthPct: (span.duration_ns / total) * 100,
      children: [],
    });
  }
  const roots: FlameNode[] = [];
  for (const node of byId.values()) {
    const parentId = node.span.parent_span_id;
    const parent = parentId ? byId.get(parentId) : undefined;
    if (parent && parent !== node) parent.children.push(node);
    else roots.push(node);
  }
  const byStart = (a: FlameNode, b: FlameNode): number =>
    a.span.start_ns - b.span.start_ns || b.span.duration_ns - a.span.duration_ns;
  const sortDeep = (nodes: FlameNode[]): void => {
    nodes.sort(byStart);
    nodes.forEach((node) => sortDeep(node.children));
  };
  sortDeep(roots);
  return roots;
}

/** One node of the aggregated flame tree (`GET /trace/flame`). */
export interface FlameAggNode {
  name: string;
  value_ns: number;
  count: number;
  children: FlameAggNode[];
}

function normalizeAgg(raw: unknown): FlameAggNode | null {
  const obj = asRecord(raw);
  if (!obj || typeof obj.name !== 'string') return null;
  const num = (v: unknown): number => (typeof v === 'number' && Number.isFinite(v) && v > 0 ? v : 0);
  return {
    name: obj.name,
    value_ns: num(obj.value_ns),
    count: num(obj.count),
    children: Array.isArray(obj.children)
      ? obj.children
          .map((child) => normalizeAgg(child))
          .filter((child): child is FlameAggNode => child != null)
      : [],
  };
}

/** The backend tree, or an empty zero root when the payload is not a tree. */
export function normalizeFlame(raw: unknown): FlameAggNode {
  return normalizeAgg(raw) ?? { name: 'all', value_ns: 0, count: 0, children: [] };
}

export interface AggRow {
  node: FlameAggNode;
  depth: number;
  leftPct: number;
  widthPct: number;
  path: string[];
}

/**
 * DFS rows for the aggregated flame: each node sits at the accumulated offset
 * of its left siblings, widths measured over the root total. A zero root
 * yields just its own zero-width row, so the empty state renders honestly.
 */
export function aggRows(root: FlameAggNode): AggRow[] {
  const total = root.value_ns;
  const rows: AggRow[] = [];
  const walk = (node: FlameAggNode, depth: number, leftPct: number, path: string[]): void => {
    const widthPct = total > 0 ? (node.value_ns / total) * 100 : 0;
    rows.push({ node, depth, leftPct, widthPct, path: [...path, node.name] });
    let offset = leftPct;
    for (const child of node.children) {
      walk(child, depth + 1, offset, [...path, node.name]);
      offset += total > 0 ? (child.value_ns / total) * 100 : 0;
    }
  };
  walk(root, 0, 0, []);
  return rows;
}

export interface AggLevel {
  depth: number;
  rows: AggRow[];
}

/**
 * The icicle bands: rows grouped by depth so each level renders as one strip
 * where siblings sit side by side inside their parent's segment. Because a
 * parent's value is the sum of its children, every level partitions its
 * parent's width exactly and no segment escapes the root.
 */
export function aggLevels(root: FlameAggNode): AggLevel[] {
  const byDepth = new Map<number, AggRow[]>();
  for (const row of aggRows(root)) {
    const bucket = byDepth.get(row.depth);
    if (bucket) bucket.push(row);
    else byDepth.set(row.depth, [row]);
  }
  return [...byDepth.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([depth, rows]) => ({ depth, rows }));
}

/** Caps what gets rendered; the hidden count feeds the visible note. */
export function capSpans<T>(items: T[], cap: number): { shown: T[]; hidden: number } {
  return {
    shown: items.slice(0, cap),
    hidden: Math.max(0, items.length - cap),
  };
}

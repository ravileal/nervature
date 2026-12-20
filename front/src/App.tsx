import FooterNote from '@ravileal/ui/components/FooterNote';
import { useCallback, useEffect, useRef, useState } from 'react';

import type { Flow, Pipeline, PipelineEventsPage, PipelineQueue, PipelineRun, PipelineRunDetail, Status, Trace } from './api';
import { anchorLabel, approvePipelineRun, errorMessage, fetchFlow, fetchPipelines, fetchPipelineEvents, fetchPipelineQueue, fetchPipelineRun, fetchPipelineRuns, fetchStatus, fetchTrace, rejectPipelineRun, triggerPipeline, triggeredRunId } from './api';
import DetailSheet from './components/DetailSheet';
import type { DetailNode } from './components/DetailSheet';
import GraphView from './components/GraphView';
import ListView from './components/ListView';
import MeshView from './components/MeshView';
import PipelinesView from './components/PipelinesView';
import QueueView from './components/QueueView';
import Schedules from './components/Schedules';
import SequenceView from './components/SequenceView';
import Shell from './components/Shell';
import SpanTraceView from './components/SpanTraceView';
import TraceView from './components/TraceView';
import { isView } from './views';
import type { View } from './views';

// Same four keys the vanilla page persisted, so a browser that has used the old
// front keeps its tab, its anchor and its sequence window.
const LS_VIEW = 'hub.view';
const LS_ANCHOR = 'hub.anchor';
const LS_TOPIC = 'hub.seq.topic';
const LS_PER = 'hub.seq.per';

const PER_OPTIONS = [3, 5, 10];
/** How many of the newest durable pipeline events the Fila tab keeps on screen. */
const QUEUE_EVENTS_LIMIT = 50;
/** Page refresh cadence; `document.hidden` pauses it exactly like the vanilla page. */
const POLL_MS = 10_000;
/**
 * A `/status` tick also refreshes the sequence and the trace. The guard keeps a
 * user action (which forces) from racing the tick into two fetches at once.
 */
const GUARD_MS = 1500;

function readKey(key: string): string {
  try {
    return localStorage.getItem(key) ?? '';
  } catch {
    return '';
  }
}

function writeKey(key: string, value: string): void {
  try {
    localStorage.setItem(key, value);
  } catch {
    // Private mode / disabled storage: the page still works, it just forgets.
  }
}

function dropKey(key: string): void {
  try {
    localStorage.removeItem(key);
  } catch {
    // Same as above.
  }
}

function startView(): View {
  const stored = readKey(LS_VIEW);
  return isView(stored) ? stored : 'graph';
}

function startPer(): number {
  const stored = Number(readKey(LS_PER));
  return PER_OPTIONS.includes(stored) ? stored : 3;
}

export default function App() {
  const [status, setStatus] = useState<Status | null>(null);
  const [statusError, setStatusError] = useState<string | null>(null);
  const [view, setViewState] = useState<View>(startView);
  const [anchorKey, setAnchorKey] = useState<string>(() => readKey(LS_ANCHOR));
  const [per, setPer] = useState<number>(startPer);
  const [topic, setTopic] = useState<string>(() => readKey(LS_TOPIC));
  const [flow, setFlow] = useState<Flow | null>(null);
  const [flowError, setFlowError] = useState<string | null>(null);
  const [trace, setTrace] = useState<Trace | null>(null);
  const [traceError, setTraceError] = useState<string | null>(null);
  // The graph is the only thing that opens this today; it is wired so the next
  // step only has to call `setSelected`.
  const [selected, setSelected] = useState<DetailNode | null>(null);

  const [pipelines, setPipelines] = useState<Pipeline[] | null>(null);
  const [pipelineRuns, setPipelineRuns] = useState<PipelineRun[] | null>(null);
  const [selectedRun, setSelectedRun] = useState<PipelineRunDetail | null>(null);
  const [runDetailOpen, setRunDetailOpen] = useState(false);
  const [pipelineError, setPipelineError] = useState<string | null>(null);
  const [selectedPipeline, setSelectedPipeline] = useState<string | null>(null);
  const [pipelinesLoading, setPipelinesLoading] = useState(false);
  const [triggerBusySlug, setTriggerBusySlug] = useState<string | null>(null);
  const [triggerError, setTriggerError] = useState<string | null>(null);
  const [runActionBusy, setRunActionBusy] = useState<'approve' | 'reject' | null>(null);
  const [runActionError, setRunActionError] = useState<string | null>(null);

  // The Fila tab reads two endpoints that fail independently: the queue
  // (`/pipeline-queue`) and the events feed (`/pipeline-events`), so each keeps
  // its own data + error and one failing endpoint degrades only its own section.
  const [queue, setQueue] = useState<PipelineQueue | null>(null);
  const [queueError, setQueueError] = useState<string | null>(null);
  const [queueLoading, setQueueLoading] = useState(false);
  const [queueEvents, setQueueEvents] = useState<PipelineEventsPage | null>(null);
  const [queueEventsError, setQueueEventsError] = useState<string | null>(null);

  const flowInflight = useRef(false);
  const flowLast = useRef(0);
  const traceInflight = useRef(false);
  const traceLast = useRef(0);
  const selectedRunRef = useRef<PipelineRunDetail | null>(null);
  selectedRunRef.current = selectedRun;

  /** `/flow` is only fetched while the Sequence view is on screen, as before. */
  const loadFlow = useCallback(async (nextPer: number, nextTopic: string, force = false) => {
    if (flowInflight.current) return;
    // The boot hits the sequence twice (the `/status` tick and the tab change):
    // the guard collapses those into one fetch, a user choice passes over it.
    if (!force && Date.now() - flowLast.current < GUARD_MS) return;
    flowInflight.current = true;
    flowLast.current = Date.now();
    try {
      setFlow(await fetchFlow(nextPer, nextTopic));
      setFlowError(null);
    } catch (error) {
      setFlowError(errorMessage(error));
    } finally {
      flowInflight.current = false;
    }
  }, []);

  /** `/trace` is only fetched when an anchor is selected. */
  const loadTrace = useCallback(async (key: string, force = false) => {
    if (!key || traceInflight.current) return;
    if (!force && Date.now() - traceLast.current < GUARD_MS) return;
    traceInflight.current = true;
    traceLast.current = Date.now();
    try {
      setTrace(await fetchTrace(key));
      setTraceError(null);
    } catch (error) {
      setTraceError(errorMessage(error));
    } finally {
      traceInflight.current = false;
    }
  }, []);

  const loadPipelines = useCallback(async (opts?: { background?: boolean }) => {
    if (!opts?.background) setPipelinesLoading(true);
    try {
      const next = await fetchPipelines();
      setPipelines(next);
      setPipelineError(null);
      if (selectedPipeline == null && next.length) {
        setSelectedPipeline(next[0].slug);
      }
    } catch (error) {
      setPipelineError(errorMessage(error));
    } finally {
      if (!opts?.background) setPipelinesLoading(false);
    }
  }, [selectedPipeline]);

  const loadPipelineRun = useCallback(async (id: number | string) => {
    try {
      const next = await fetchPipelineRun(id);
      setSelectedRun(next);
      setPipelineError(null);
      setRunActionError(null);
    } catch (error) {
      setPipelineError(errorMessage(error));
    }
  }, []);

  const loadPipelineRuns = useCallback(async (slug: string, opts?: { autoSelectLatest?: boolean; selectRunId?: number | string }) => {
    if (!slug) return;
    try {
      const next = await fetchPipelineRuns(slug, 50);
      setPipelineRuns(next);
      setPipelineError(null);
      if (opts?.selectRunId != null) {
        void loadPipelineRun(opts.selectRunId);
        return;
      }
      if (opts?.autoSelectLatest && !selectedRunRef.current && next.length) {
        const latest = [...next].sort((a, b) => {
          const ta = Date.parse(a.created_at || a.started_at || '') || 0;
          const tb = Date.parse(b.created_at || b.started_at || '') || 0;
          return tb - ta || Number(b.id) - Number(a.id);
        })[0];
        if (latest) void loadPipelineRun(latest.id);
      }
    } catch (error) {
      setPipelineError(errorMessage(error));
    }
  }, [loadPipelineRun]);

  /**
   * The Fila tab reads: queue and events land independently (Promise.allSettled),
   * so a late or failed events response never hides the queue and vice versa.
   * Background ticks keep the current data on screen and only refresh errors.
   */
  const loadQueue = useCallback(async (opts?: { background?: boolean }) => {
    if (!opts?.background) setQueueLoading(true);
    const [queueResult, eventsResult] = await Promise.allSettled([
      fetchPipelineQueue(),
      fetchPipelineEvents({ limit: QUEUE_EVENTS_LIMIT }),
    ]);
    if (queueResult.status === 'fulfilled') {
      setQueue(queueResult.value);
      setQueueError(null);
    } else {
      setQueueError(errorMessage(queueResult.reason));
    }
    if (eventsResult.status === 'fulfilled') {
      setQueueEvents(eventsResult.value);
      setQueueEventsError(null);
    } else {
      setQueueEventsError(errorMessage(eventsResult.reason));
    }
    if (!opts?.background) setQueueLoading(false);
  }, []);

  // Latest state, read from the 10 s tick without re-creating the interval.
  const flowTick = useCallback(() => loadFlow(per, topic), [loadFlow, per, topic]);
  const traceTick = useCallback(() => (anchorKey ? loadTrace(anchorKey) : undefined), [loadTrace, anchorKey]);
  const pipelineTick = useCallback((opts?: { background?: boolean }) => {
    void loadPipelines(opts);
    if (selectedPipeline) void loadPipelineRuns(selectedPipeline, { autoSelectLatest: true });
  }, [loadPipelines, loadPipelineRuns, selectedPipeline]);
  const queueTick = useCallback((opts?: { background?: boolean }) => {
    void loadQueue(opts);
  }, [loadQueue]);
  const viewRef = useRef(view);
  const anchorRef = useRef(anchorKey);
  const flowTickRef = useRef(flowTick);
  const traceTickRef = useRef(traceTick);
  const pipelineTickRef = useRef(pipelineTick);
  const queueTickRef = useRef(queueTick);
  viewRef.current = view;
  anchorRef.current = anchorKey;
  flowTickRef.current = flowTick;
  traceTickRef.current = traceTick;
  pipelineTickRef.current = pipelineTick;
  queueTickRef.current = queueTick;

  useEffect(() => {
    let alive = true;

    const run = async () => {
      try {
        const next = await fetchStatus();
        if (!alive) return;
        setStatus(next);
        setStatusError(null);
        // The sequence and the trace ride the same tick as the page refresh;
        // otherwise they would only move on a tab change or an anchor click.
        if (viewRef.current === 'seq') void flowTickRef.current();
        if (viewRef.current === 'pipelines') void pipelineTickRef.current({ background: true });
        if (viewRef.current === 'queue') void queueTickRef.current({ background: true });
        if (anchorRef.current) void traceTickRef.current();
      } catch (error) {
        if (!alive) return;
        setStatusError(errorMessage(error));
      }
    };

    void run();
    const timer = window.setInterval(() => {
      if (!document.hidden) void run();
    }, POLL_MS);
    const onVisibility = () => {
      if (!document.hidden) void run();
    };
    document.addEventListener('visibilitychange', onVisibility);

    return () => {
      alive = false;
      window.clearInterval(timer);
      document.removeEventListener('visibilitychange', onVisibility);
    };
  }, []);

  const onView = (next: View) => {
    setViewState(next);
    writeKey(LS_VIEW, next);
  };

  // Entering the Sequence tab loads it right away: the topic list and the window
  // come from different routes, so waiting for the next tick leaves it blank.
  useEffect(() => {
    if (view === 'seq') void flowTick();
  }, [view, flowTick]);

  // Entering the Pipelines tab loads the list (and the selected pipeline's runs)
  // right away instead of waiting for the next 10 s tick.
  useEffect(() => {
    if (view === 'pipelines') void pipelineTick();
  }, [view, pipelineTick]);

  // Entering the Fila tab loads the queue and the events feed right away.
  useEffect(() => {
    if (view === 'queue') void loadQueue();
  }, [view, loadQueue]);

  // A chosen anchor is written and loaded immediately (a user pick beats the guard).
  useEffect(() => {
    if (!anchorKey) return;
    writeKey(LS_ANCHOR, anchorKey);
    void loadTrace(anchorKey, true);
  }, [anchorKey, loadTrace]);

  // Selecting a pipeline loads its runs right away.
  useEffect(() => {
    if (selectedPipeline) {
      setSelectedRun(null);
      setRunActionError(null);
      void loadPipelineRuns(selectedPipeline, { autoSelectLatest: true });
    }
  }, [selectedPipeline, loadPipelineRuns]);

  // With no stored anchor, the newest one the proxy extracted becomes the pick.
  useEffect(() => {
    if (!status || anchorKey) return;
    const first = status.anchors?.[0];
    if (first) setAnchorKey(anchorLabel(first));
  }, [status, anchorKey]);

  // A topic that no longer exists cannot stay selected (the select would lie).
  useEffect(() => {
    if (!status) return;
    if (topic && !status.topics.some((entry) => entry.name === topic)) {
      setTopic('');
      dropKey(LS_TOPIC);
    }
  }, [status, topic]);

  const onPer = (next: number) => {
    setPer(next);
    writeKey(LS_PER, String(next));
    void loadFlow(next, topic, true);
  };

  const onTopic = (next: string) => {
    setTopic(next);
    writeKey(LS_TOPIC, next);
    void loadFlow(per, next, true);
  };

  const onSelectPipeline = (slug: string) => {
    if (slug === selectedPipeline) return;
    setSelectedPipeline(slug);
    setPipelineRuns(null);
    setSelectedRun(null);
    setRunDetailOpen(false);
    setTriggerError(null);
    setRunActionError(null);
  };

  const onTriggerPipeline = async (slug: string) => {
    setTriggerBusySlug(slug);
    setTriggerError(null);
    try {
      const res = await triggerPipeline(slug);
      const runId = triggeredRunId(res);
      setPipelineError(null);
      await loadPipelines();
      if (runId != null) {
        await loadPipelineRuns(slug, { selectRunId: runId });
      } else {
        await loadPipelineRuns(slug, { autoSelectLatest: true });
      }
    } catch (error) {
      setTriggerError(errorMessage(error));
    } finally {
      setTriggerBusySlug(null);
    }
  };

  const onApproveRun = async (id: number | string) => {
    setRunActionBusy('approve');
    setRunActionError(null);
    try {
      await approvePipelineRun(id);
      await loadPipelineRun(id);
      if (selectedPipeline) await loadPipelineRuns(selectedPipeline);
    } catch (error) {
      setRunActionError(errorMessage(error));
    } finally {
      setRunActionBusy(null);
    }
  };

  const onRejectRun = async (id: number | string) => {
    setRunActionBusy('reject');
    setRunActionError(null);
    try {
      await rejectPipelineRun(id);
      await loadPipelineRun(id);
      if (selectedPipeline) await loadPipelineRuns(selectedPipeline);
    } catch (error) {
      setRunActionError(errorMessage(error));
    } finally {
      setRunActionBusy(null);
    }
  };

  const onSelectRun = (id: number | string) => {
    setRunActionError(null);
    setRunDetailOpen(true);
    void loadPipelineRun(id);
  };

  const topics = status?.topics ?? [];

  return (
    <>
      <Shell
        hub={status?.hub ?? null}
        stats={status?.stats ?? null}
        error={statusError}
        view={view}
        onView={onView}
      >
        {view === 'graph' ? <GraphView topics={topics} onSelectNode={setSelected} /> : null}
        {view === 'list' ? <ListView topics={topics} /> : null}
        {view === 'seq' ? (
          <SequenceView
            topics={topics.map((entry) => entry.name)}
            per={per}
            topic={topic}
            flow={flow}
            error={flowError}
            onPer={onPer}
            onTopic={onTopic}
          />
        ) : null}
        {view === 'queue' ? (
          <QueueView
            queue={queue}
            queueError={queueError}
            events={queueEvents}
            eventsError={queueEventsError}
            loading={queueLoading}
            retrying={queueLoading}
            onRetry={() => { void loadQueue(); }}
          />
        ) : null}
        {view === 'mesh' ? <MeshView /> : null}
        {view === 'pipelines' ? (
          <PipelinesView
            pipelines={pipelines}
            runs={pipelineRuns}
            selectedRun={selectedRun}
            detailOpen={runDetailOpen}
            error={pipelineError}
            loading={pipelinesLoading}
            selectedPipeline={selectedPipeline}
            onSelectPipeline={onSelectPipeline}
            onSelectRun={onSelectRun}
            onCloseDetail={() => { setRunDetailOpen(false); setRunActionError(null); }}
            onApproveRun={(id) => { void onApproveRun(id); }}
            onRejectRun={(id) => { void onRejectRun(id); }}
            onTriggerPipeline={(slug) => { void onTriggerPipeline(slug); }}
            triggerBusySlug={triggerBusySlug}
            triggerError={triggerError}
            runActionBusy={runActionBusy}
            runActionError={runActionError}
          />
        ) : null}
        <Schedules activities={status?.activities ?? []} />
        <TraceView
          anchors={status?.anchors ?? []}
          anchorKey={anchorKey}
          trace={trace}
          error={traceError}
          onAnchor={setAnchorKey}
        />
        <SpanTraceView />
        <FooterNote>
          each particle is one event received · probes run from inside the docker network ·
          auto-refresh 10s
        </FooterNote>
      </Shell>
      <DetailSheet node={selected} onClose={() => setSelected(null)} />
    </>
  );
}

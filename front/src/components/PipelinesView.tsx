import { Badge } from '@ravileal/ui/components/Badge';
import { Section } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';
import { ListRow } from '@ravileal/ui/components/ListScreen';
import { SegmentedControl } from '@ravileal/ui/components/SegmentedControl';
import StatusDot from '@ravileal/ui/components/StatusDot';
import ToneText from '@ravileal/ui/components/ToneText';
import type { Tone } from '@ravileal/ui';

import { useState } from 'react';

import type { Pipeline, PipelineRun, PipelineRunDetail, PipelineStage } from '../api';
import { rel } from '../format';
import PipelineDiagram from './PipelineDiagram';
import RunDetailDrawer from './RunDetailDrawer';
import DetailSheet from './DetailSheet';
import type { DetailNode } from './DetailSheet';

export interface PipelinesViewProps {
  pipelines?: Pipeline[] | null;
  runs?: PipelineRun[] | null;
  selectedRun?: PipelineRunDetail | null;
  /** When false, the run detail drawer is closed but `selectedRun` is still used by the diagram. */
  detailOpen?: boolean;
  error?: string | null;
  loading?: boolean;
  selectedPipeline?: string | null;
  initialMode?: 'list' | 'diagram';
  onSelectPipeline?: (slug: string) => void;
  onSelectRun?: (id: number | string) => void;
  onCloseDetail?: () => void;
  onApproveRun?: (id: number | string) => void;
  onRejectRun?: (id: number | string) => void;
  onTriggerPipeline?: (slug: string) => void;
  triggerBusySlug?: string | null;
  triggerError?: string | null;
  runActionBusy?: 'approve' | 'reject' | null;
  runActionError?: string | null;
}

function runTone(status: string): Tone {
  const s = String(status || '').toLowerCase();
  if (s === 'succeeded' || s === 'success' || s === 'completed' || s === 'ok') return 'success';
  if (s === 'failed' || s === 'error' || s === 'cancelled' || s === 'rejected') return 'danger';
  if (s === 'running' || s === 'pending' || s === 'queued' || s === 'waiting') return 'warning';
  return 'neutral';
}

const MODE_TABS = [
  { value: 'list', label: 'Lista' },
  { value: 'diagram', label: 'Diagrama' },
];

export default function PipelinesView(props: PipelinesViewProps) {
  const { pipelines, runs, selectedRun, detailOpen = false, error, loading, selectedPipeline } = props;
  const { initialMode = 'list' } = props;
  const { onSelectPipeline, onSelectRun, onCloseDetail, onApproveRun, onRejectRun } = props;
  const { onTriggerPipeline, triggerBusySlug = null, triggerError = null } = props;
  const { runActionBusy = null, runActionError = null } = props;
  const pipelineList = Array.isArray(pipelines) ? pipelines : [];
  const runList = Array.isArray(runs) ? runs : [];
  const [mode, setMode] = useState<'list' | 'diagram'>(initialMode);
  const [selectedStage, setSelectedStage] = useState<string | null>(null);

  const [internalSelected, setInternalSelected] = useState<string | null>(pipelineList[0]?.slug ?? null);

  const currentPipeline =
    selectedPipeline != null ? selectedPipeline : internalSelected;
  const selectedPipelineObj = pipelineList.find((p) => p.slug === currentPipeline) ?? pipelineList[0] ?? null;

  const notifyPipeline = (slug: string) => {
    setInternalSelected(slug);
    onSelectPipeline?.(slug);
  };

  const notifyRun = (id: number | string) => {
    onSelectRun?.(id);
  };

  const stages = selectedPipelineObj?.stages ?? [];
  const selectedStageObj = stages.find((s) => s.name === selectedStage) ?? null;
  const selectedStageIndex = selectedStageObj ? stages.findIndex((s) => s.name === selectedStageObj.name) : -1;
  const effectiveDeps = selectedStageObj
    ? (selectedStageObj.depends_on && selectedStageObj.depends_on.length > 0
        ? selectedStageObj.depends_on
        : (selectedStageIndex > 0 ? [stages[selectedStageIndex - 1].name] : []))
    : [];
  const stageDetail: DetailNode | null = selectedStageObj
    ? {
        title: selectedStageObj.name,
        kind: 'stage',
        note: selectedStageObj.description ?? undefined,
        rows: [
          { label: 'Comando', value: selectedStageObj.command || '—', icon: '▣' },
          { label: 'Timeout', value: selectedStageObj.timeout_ms != null ? `${selectedStageObj.timeout_ms} ms` : 'padrão', icon: '⏱' },
          { label: 'Docker', value: selectedStageObj.docker ? 'sim' : 'não', icon: '◈' },
          { label: 'Tentativas', value: selectedStageObj.max_attempts != null ? String(selectedStageObj.max_attempts) : '5 (padrão)', icon: '↻' },
          { label: 'Backoff', value: selectedStageObj.backoff_ms != null ? `${selectedStageObj.backoff_ms} ms` : '30.000 ms (padrão)', icon: '↔' },
          { label: 'Depende de', value: effectiveDeps.length ? effectiveDeps.join(', ') : '—', icon: '↳' },
          { label: 'Env', value: selectedStageObj.env?.length ? selectedStageObj.env.join(', ') : '—', icon: '◌' },
        ],
      }
    : null;

  return (
    <>
      <Section title="Pipelines" contentClassName="hub-flush">
        <div style={{ padding: '8px 20px' }}>
          <SegmentedControl
            items={MODE_TABS}
            value={mode}
            onChange={(next) => setMode(next as 'list' | 'diagram')}
            ariaLabel="pipeline view mode"
            size="sm"
          />
        </div>
        {triggerError ? (
          <div className="hub-action-error hub-action-error--section" role="alert">
            {`Trigger failed: ${triggerError}`}
          </div>
        ) : null}
        {loading ? (
          <div className="hub-empty-row">loading pipelines…</div>
        ) : pipelineList.length ? (
          pipelineList.map((pipeline) => {
            const triggering = triggerBusySlug === pipeline.slug;
            return (
              <ListRow
                key={pipeline.slug}
                className={`hub-pipeline-row${currentPipeline === pipeline.slug ? ' hub-pipeline-row--selected' : ''}`}
                style={{ alignItems: 'flex-start', gap: 10, padding: '10px 20px', cursor: 'pointer' }}
                onClick={() => notifyPipeline(pipeline.slug)}
              >
                <StatusDot
                  className="hub-row-dot"
                  tone={pipeline.enabled ? 'success' : 'neutral'}
                  title={pipeline.enabled ? 'enabled' : 'disabled'}
                />
                <div className="hub-who">
                  <div className="hub-name">
                    <span>{pipeline.name}</span>
                    <Badge variant="outline" tone="neutral">
                      {pipeline.slug}
                    </Badge>
                  </div>
                  <div className="hub-target" title={pipeline.description ?? ''}>
                    {pipeline.description ?? 'no description'}
                  </div>
                </div>
                <div className="hub-right hub-pipeline-actions">
                  <ToneText tone={pipeline.enabled ? 'success' : 'neutral'} size="md">
                    {pipeline.enabled ? 'enabled' : 'disabled'}
                  </ToneText>
                  <div className="hub-sub">{`${Array.isArray(pipeline.stages) ? pipeline.stages.length : 0} stages`}</div>
                  <button
                    type="button"
                    className="hub-run-trigger"
                    aria-label={`Run ${pipeline.name}`}
                    disabled={triggerBusySlug != null}
                    onClick={(e) => {
                      e.stopPropagation();
                      onTriggerPipeline?.(pipeline.slug);
                    }}
                  >
                    {triggering ? 'Running…' : 'Run'}
                  </button>
                </div>
              </ListRow>
            );
          })
        ) : error ? (
          <div className="hub-empty-row">{`pipelines unavailable: ${error}`}</div>
        ) : (
          <EmptyState title="no pipelines declared" description="declare a pipeline in config and it shows up here" />
        )}
      </Section>

      {mode === 'diagram' ? (
        <PipelineDiagram
          pipeline={selectedPipelineObj}
          run={selectedRun}
          error={error}
          loading={loading}
          selectedStage={selectedStage}
          onSelectStage={(name) => setSelectedStage(name)}
        />
      ) : null}

      <Section title="Runs" contentClassName="hub-flush">
        {loading ? (
          <div className="hub-empty-row">loading runs…</div>
        ) : error ? (
          <div className="hub-empty-row">{`runs unavailable: ${error}`}</div>
        ) : runList.length ? (
          runList.map((run) => (
            <ListRow
              key={run.id}
              className="hub-run-row"
              style={{ alignItems: 'flex-start', gap: 10, padding: '10px 20px' }}
            >
              <StatusDot className="hub-row-dot" tone={runTone(run.status)} title={run.status} />
              <div className="hub-who">
                <div className="hub-name">
                  <span>{`#${run.id}`}</span>
                  <Badge variant="outline" tone="neutral">
                    {run.trigger}
                  </Badge>
                </div>
                <div className="hub-target" title={run.trigger_key}>
                  {run.trigger_key}
                </div>
              </div>
              <div className="hub-right">
                <ToneText tone={runTone(run.status)} size="md">
                  {run.status}
                </ToneText>
                <div className="hub-sub">
                  {`started ${run.started_at ? rel(run.started_at) : '—'} · finished ${run.finished_at ? rel(run.finished_at) : '—'}`}
                </div>
                <button
                  type="button"
                  className="hub-run-detail"
                  onClick={() => notifyRun(run.id)}
                >
                  detail
                </button>
              </div>
            </ListRow>
          ))
        ) : (
          <div className="hub-empty-row">no runs yet</div>
        )}
      </Section>

      <RunDetailDrawer
        run={detailOpen ? (selectedRun ?? null) : null}
        onClose={onCloseDetail ?? (() => undefined)}
        onApprove={onApproveRun}
        onReject={onRejectRun}
        actionBusy={runActionBusy}
        actionError={runActionError}
      />

      <DetailSheet node={stageDetail} onClose={() => setSelectedStage(null)} />
    </>
  );
}

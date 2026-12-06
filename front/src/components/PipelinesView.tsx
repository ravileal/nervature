import { Badge } from '@ravileal/ui/components/Badge';
import { Section } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';
import { ListRow } from '@ravileal/ui/components/ListScreen';
import { SegmentedControl } from '@ravileal/ui/components/SegmentedControl';
import StatusDot from '@ravileal/ui/components/StatusDot';
import ToneText from '@ravileal/ui/components/ToneText';
import type { Tone } from '@ravileal/ui';

import { useState } from 'react';

import type { Pipeline, PipelineRun, PipelineRunDetail } from '../api';
import { rel } from '../format';
import DetailSheet from './DetailSheet';
import type { DetailNode } from './DetailSheet';
import PipelineDiagram from './PipelineDiagram';

export interface PipelinesViewProps {
  pipelines?: Pipeline[] | null;
  runs?: PipelineRun[] | null;
  selectedRun?: PipelineRunDetail | null;
  error?: string | null;
  loading?: boolean;
  selectedPipeline?: string | null;
  onSelectPipeline?: (slug: string) => void;
  onSelectRun?: (id: number | string) => void;
  onCloseDetail?: () => void;
  onApproveRun?: (id: number | string) => void;
  onRejectRun?: (id: number | string) => void;
}

function runTone(status: string): Tone {
  const s = String(status || '').toLowerCase();
  if (s === 'succeeded' || s === 'success' || s === 'completed' || s === 'ok') return 'success';
  if (s === 'failed' || s === 'error' || s === 'cancelled') return 'danger';
  if (s === 'running' || s === 'pending' || s === 'queued') return 'warning';
  return 'neutral';
}

function outputText(value: unknown): string {
  if (value == null) return '';
  if (typeof value === 'string') return value;
  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}

function tail(value: unknown, n = 240): string {
  const text = outputText(value);
  if (text.length <= n) return text;
  return `…${text.slice(-n)}`;
}

function toDetailNode(detail: PipelineRunDetail): DetailNode {
  const run = detail.run;
  return {
    title: `Run #${run.id}`,
    kind: 'run',
    rows: [
      { label: 'status', value: run.status },
      { label: 'trigger', value: run.trigger },
      { label: 'trigger_key', value: run.trigger_key },
      { label: 'started', value: run.started_at ?? '—' },
      { label: 'finished', value: run.finished_at ?? '—' },
      { label: 'error', value: run.error ?? '—' },
    ],
    note: (Array.isArray(detail.steps) ? detail.steps : []).map((step) => `${step.name} (${step.status})`).join(' · '),
  };
}

const MODE_TABS = [
  { value: 'list', label: 'Lista' },
  { value: 'diagram', label: 'Diagrama' },
];

export default function PipelinesView(props: PipelinesViewProps) {
  const { pipelines, runs, selectedRun, error, loading, selectedPipeline } = props;
  const { onSelectPipeline, onSelectRun, onCloseDetail, onApproveRun, onRejectRun } = props;
  const pipelineList = Array.isArray(pipelines) ? pipelines : [];
  const runList = Array.isArray(runs) ? runs : [];
  const [mode, setMode] = useState<'list' | 'diagram'>('list');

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

  const notifyClose = () => {
    onCloseDetail?.();
  };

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
        {loading ? (
          <div className="hub-empty-row">loading pipelines…</div>
        ) : pipelineList.length ? (
          pipelineList.map((pipeline) => (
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
              <div className="hub-right">
                <ToneText tone={pipeline.enabled ? 'success' : 'neutral'} size="md">
                  {pipeline.enabled ? 'enabled' : 'disabled'}
                </ToneText>
                <div className="hub-sub">{`${Array.isArray(pipeline.stages) ? pipeline.stages.length : 0} stages`}</div>
              </div>
            </ListRow>
          ))
        ) : error ? (
          <div className="hub-empty-row">{`pipelines unavailable: ${error}`}</div>
        ) : (
          <EmptyState title="no pipelines declared" description="declare a pipeline in config and it shows up here" />
        )}
      </Section>

      {mode === 'diagram' ? (
        <PipelineDiagram pipeline={selectedPipelineObj} run={selectedRun} error={error} loading={loading} />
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

      {selectedRun ? (
        <Section title={`Run #${selectedRun.run.id}`} contentClassName="hub-flush">
          {selectedRun.run.status === 'waiting' ? (
            <div style={{ padding: '10px 20px', display: 'flex', gap: 8, alignItems: 'center' }}>
              <ToneText tone="warning" size="md">Aguardando aprovação</ToneText>
              <button type="button" className="hub-run-detail" onClick={() => onApproveRun?.(selectedRun.run.id)}>approve</button>
              <button type="button" className="hub-run-close" onClick={() => onRejectRun?.(selectedRun.run.id)}>reject</button>
            </div>
          ) : null}
          {Array.isArray(selectedRun.steps) && selectedRun.steps.length ? (
            selectedRun.steps.map((step) => (
              <div key={step.id} className="hub-step-row" style={{ padding: '10px 20px' }}>
                <div className="hub-name">
                  <span>{step.name}</span>
                  <Badge variant="outline" tone="neutral">
                    {step.status}
                  </Badge>
                  <span className="hub-sub">{` · ${step.attempt_count} attempts`}</span>
                </div>
                <div className="hub-target">{step.command}</div>
                <div className="hub-sub">
                  {`started ${step.started_at ? rel(step.started_at) : '—'} · finished ${step.finished_at ? rel(step.finished_at) : '—'}`}
                </div>
                {Array.isArray(step.attempts) && step.attempts.length ? (
                  <div className="hub-attempts">
                    {step.attempts.map((attempt) => (
                      <div key={attempt.id} className="hub-attempt-row" style={{ padding: '6px 0' }}>
                        <div className="hub-sub">
                          {`attempt ${attempt.attempt} · exit ${attempt.exit_code ?? '—'} · ${attempt.ms ?? '—'} ms`}
                        </div>
                        {attempt.error ? <div className="hub-empty-row">{attempt.error}</div> : null}
                        <pre className="hub-output-tail">{tail(attempt.output)}</pre>
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="hub-empty-row">no attempts</div>
                )}
              </div>
            ))
          ) : (
            <div className="hub-empty-row">no steps</div>
          )}
          <button type="button" className="hub-run-close" onClick={notifyClose}>
            close
          </button>
        </Section>
      ) : null}

      <DetailSheet node={selectedRun ? toDetailNode(selectedRun) : null} onClose={notifyClose} />
    </>
  );
}
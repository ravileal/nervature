import { Badge } from '@ravileal/ui/components/Badge';
import { Section } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';
import { ListRow } from '@ravileal/ui/components/ListScreen';
import StatusDot from '@ravileal/ui/components/StatusDot';
import ToneText from '@ravileal/ui/components/ToneText';
import type { Tone } from '@ravileal/ui';

import { useState } from 'react';

import type { Pipeline, PipelineRun, PipelineRunDetail } from '../api';
import { rel } from '../format';
import DetailSheet from './DetailSheet';
import type { DetailNode } from './DetailSheet';

interface Callbacks {
  onSelectPipeline?: (slug: string) => void;
  onPipelineChange?: (slug: string) => void;
  onPipelineSelect?: (slug: string) => void;
  onChangePipeline?: (slug: string) => void;
  onPipeline?: (slug: string) => void;
  onSelectRun?: (id: number | string) => void;
  onSelect?: (id: number | string) => void;
  onRunSelect?: (id: number | string) => void;
  onOpenRun?: (id: number | string) => void;
  onOpen?: (id: number | string) => void;
  onDetail?: (id: number | string) => void;
  onRunDetail?: (id: number | string) => void;
  onRunOpen?: (id: number | string) => void;
  onClose?: () => void;
  onCloseDetail?: () => void;
  onCloseRun?: () => void;
  onDismiss?: () => void;
}

export interface PipelinesViewProps extends Callbacks {
  pipelines?: Pipeline[] | null;
  runs?: PipelineRun[] | null;
  selectedRun?: PipelineRunDetail | null;
  error?: string | null;
  loading?: boolean;
  selectedPipeline?: string | null;
  [key: string]: unknown;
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
    note: detail.steps.map((step) => `${step.name} (${step.status})`).join(' · '),
  };
}

export default function PipelinesView(props: PipelinesViewProps) {
  const { pipelines, runs, selectedRun, error, loading, selectedPipeline } = props;
  const pipelineList = Array.isArray(pipelines) ? pipelines : [];
  const runList = Array.isArray(runs) ? runs : [];

  const [internalSelected, setInternalSelected] = useState<string | null>(pipelineList[0]?.slug ?? null);

  const currentPipeline =
    selectedPipeline != null ? selectedPipeline : internalSelected;

  const notifyPipeline = (slug: string) => {
    setInternalSelected(slug);
    for (const [key, value] of Object.entries(props)) {
      if (typeof value !== 'function') continue;
      if (/pipeline/i.test(key) || key === 'onSelect' || key === 'onChange' || key === 'onSelectItem') {
        if (!/run|detail|open/i.test(key)) {
          try { (value as (v: string) => void)(slug); } catch { /* ignore */ }
        }
      }
    }
  };

  const notifyRun = (id: number | string) => {
    for (const [key, value] of Object.entries(props)) {
      if (typeof value !== 'function') continue;
      if (/pipeline/i.test(key)) continue;
      if (/run|detail|open/i.test(key) || key === 'onSelect' || key === 'onOpen' || key === 'onDetail' || key === 'onSelectItem') {
        try { (value as (v: number | string) => void)(id); } catch { /* ignore */ }
      }
    }
  };

  const notifyClose = () => {
    for (const [key, value] of Object.entries(props)) {
      if (typeof value !== 'function') continue;
      if (/close|dismiss/i.test(key) || key === 'onCancel' || key === 'onHide') {
        try { (value as () => void)(); } catch { /* ignore */ }
      }
    }
  };

  return (
    <>
      <Section title="Pipelines" contentClassName="hub-flush">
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
                <div className="hub-sub">{`${pipeline.stages.length} stages`}</div>
              </div>
            </ListRow>
          ))
        ) : error ? (
          <div className="hub-empty-row">{`pipelines unavailable: ${error}`}</div>
        ) : (
          <EmptyState title="no pipelines declared" description="declare a pipeline in config and it shows up here" />
        )}
      </Section>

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
          {selectedRun.steps.length ? (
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
                {step.attempts.length ? (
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
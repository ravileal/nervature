import { Badge } from '@ravileal/ui/components/Badge';
import { Drawer } from '@ravileal/ui/components/Drawer';
import KVGrid from '@ravileal/ui/components/KVGrid';
import NoteBlock from '@ravileal/ui/components/NoteBlock';
import ToneText from '@ravileal/ui/components/ToneText';
import type { Tone } from '@ravileal/ui';

import { useState } from 'react';

import type { PipelineRunDetail, PipelineStep } from '../api';
import { rel } from '../format';

export interface RunDetailDrawerProps {
  run: PipelineRunDetail | null;
  onClose: () => void;
  onApprove?: (id: number | string) => void;
  onReject?: (id: number | string) => void;
  actionBusy?: 'approve' | 'reject' | null;
  actionError?: string | null;
}

function runTone(status: string): Tone {
  const s = String(status || '').toLowerCase();
  if (s === 'succeeded' || s === 'success' || s === 'completed' || s === 'ok') return 'success';
  if (s === 'failed' || s === 'error' || s === 'cancelled' || s === 'rejected') return 'danger';
  if (s === 'running' || s === 'pending' || s === 'queued' || s === 'waiting') return 'warning';
  return 'neutral';
}

function outputText(value: unknown): string {
  if (value == null) return '';
  if (typeof value === 'string') return value;
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

function durationMs(started: string | null, finished: string | null): number | null {
  if (!started || !finished) return null;
  const a = Date.parse(started);
  const b = Date.parse(finished);
  if (Number.isNaN(a) || Number.isNaN(b) || b < a) return null;
  return b - a;
}

function formatDuration(ms: number | null): string {
  if (ms == null) return '—';
  if (ms < 1000) return `${ms} ms`;
  const s = ms / 1000;
  if (s < 60) return `${s.toFixed(s < 10 ? 1 : 0)} s`;
  const m = Math.floor(s / 60);
  const rem = Math.round(s % 60);
  return `${m}m ${rem}s`;
}

function stepDuration(step: PipelineStep): string {
  const direct = durationMs(step.started_at, step.finished_at);
  if (direct != null) return formatDuration(direct);
  const attempts = Array.isArray(step.attempts) ? step.attempts : [];
  const total = attempts.reduce((acc, a) => acc + (typeof a.ms === 'number' ? a.ms : 0), 0);
  if (total > 0) return formatDuration(total);
  return '—';
}

async function copyText(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    try {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      const ok = document.execCommand('copy');
      document.body.removeChild(ta);
      return ok;
    } catch {
      return false;
    }
  }
}

function OutputBlock(props: { label: string; value: unknown; testId?: string }) {
  const { label, value, testId } = props;
  const text = outputText(value);
  const [copied, setCopied] = useState(false);
  if (!text) return null;
  return (
    <div className="hub-output-block" data-testid={testId}>
      <div className="hub-output-block-head">
        <span className="hub-output-label">{label}</span>
        <button
          type="button"
          className="hub-run-detail hub-copy-btn"
          onClick={() => {
            void copyText(text).then((ok) => {
              setCopied(ok);
              window.setTimeout(() => setCopied(false), 1200);
            });
          }}
        >
          {copied ? 'Copied' : 'Copy output'}
        </button>
      </div>
      <pre className="hub-output-pre">{text}</pre>
    </div>
  );
}

export function RunDetailContent(props: Omit<RunDetailDrawerProps, 'onClose'>) {
  const { run, onApprove, onReject, actionBusy = null, actionError = null } = props;
  const detail = run;
  const r = detail?.run ?? null;
  const steps = Array.isArray(detail?.steps) ? detail.steps : [];
  const busy = actionBusy != null;

  if (!r) return <NoteBlock>no run selected</NoteBlock>;

  return (
    <div className="hub-run-detail-body">
      <KVGrid
        columns={2}
        items={[
          { label: 'pipeline', value: r.pipeline_slug },
          { label: 'status', value: r.status },
          { label: 'trigger', value: r.trigger || '—' },
          { label: 'trigger_key', value: r.trigger_key || '—' },
          { label: 'created', value: r.created_at ? `${r.created_at} (${rel(r.created_at)})` : '—' },
          { label: 'started', value: r.started_at ? `${r.started_at} (${rel(r.started_at)})` : '—' },
          { label: 'finished', value: r.finished_at ? `${r.finished_at} (${rel(r.finished_at)})` : '—' },
          { label: 'duration', value: formatDuration(durationMs(r.started_at, r.finished_at)) },
        ]}
      />

      {r.error ? <NoteBlock>{`Error: ${r.error}`}</NoteBlock> : null}
      <OutputBlock label="Run input" value={r.input} testId="run-input-output" />

      {r.status === 'waiting' ? (
        <div className="hub-run-actions">
          <ToneText tone="warning" size="md">Waiting for approval</ToneText>
          <div className="hub-run-actions-buttons">
            <button
              type="button"
              className="hub-run-detail hub-action-approve"
              disabled={busy}
              onClick={() => onApprove?.(r.id)}
            >
              {actionBusy === 'approve' ? 'Approving…' : 'Approve'}
            </button>
            <button
              type="button"
              className="hub-run-close hub-action-reject"
              disabled={busy}
              onClick={() => onReject?.(r.id)}
            >
              {actionBusy === 'reject' ? 'Rejecting…' : 'Reject'}
            </button>
          </div>
          {actionError ? <div className="hub-action-error" role="alert">{actionError}</div> : null}
        </div>
      ) : actionError ? (
        <div className="hub-action-error" role="alert">{actionError}</div>
      ) : null}

      <div className="hub-steps-head">Steps</div>
      {steps.length ? (
        <div className="hub-steps-list">
          {steps.map((step) => (
            <div key={step.id} className="hub-step-row">
              <div className="hub-step-head">
                <div className="hub-name">
                  <span>{step.name}</span>
                  <Badge variant="outline" tone={runTone(step.status)}>
                    {step.status}
                  </Badge>
                </div>
                <div className="hub-step-meta">
                  <span className="hub-sub">{`attempts: ${step.attempt_count}`}</span>
                  <span className="hub-sub">{`duration: ${stepDuration(step)}`}</span>
                </div>
              </div>
              <div className="hub-target" title={step.command}>{step.command || '—'}</div>
              <div className="hub-sub">
                {`started ${step.started_at ? rel(step.started_at) : '—'} · finished ${step.finished_at ? rel(step.finished_at) : '—'}`}
              </div>
              {step.error ? <div className="hub-step-error" role="alert">{`Error: ${step.error}`}</div> : null}
              <OutputBlock label="Step output" value={step.output} />

              {Array.isArray(step.attempts) && step.attempts.length ? (
                <details className="hub-attempts-details">
                  <summary className="hub-attempts-summary">{`Attempts (${step.attempts.length})`}</summary>
                  <div className="hub-attempts">
                    {step.attempts.map((attempt) => (
                      <div key={attempt.id} className="hub-attempt-row">
                        <div className="hub-attempt-meta">
                          <span className="hub-sub">{`#${attempt.attempt}`}</span>
                          <Badge variant="outline" tone={attempt.exit_code === 0 ? 'success' : attempt.exit_code == null ? 'neutral' : 'danger'}>
                            {`exit ${attempt.exit_code ?? '—'}`}
                          </Badge>
                          <span className="hub-sub">{`${attempt.ms ?? '—'} ms`}</span>
                          <span className="hub-sub">{attempt.created_at ? rel(attempt.created_at) : '—'}</span>
                        </div>
                        {attempt.error ? <div className="hub-step-error" role="alert">{attempt.error}</div> : null}
                        <OutputBlock label={`Attempt ${attempt.attempt} output`} value={attempt.output} />
                      </div>
                    ))}
                  </div>
                </details>
              ) : (
                <div className="hub-sub hub-no-attempts">no attempts</div>
              )}
            </div>
          ))}
        </div>
      ) : (
        <div className="hub-empty-row">no steps</div>
      )}
    </div>
  );
}

export default function RunDetailDrawer(props: RunDetailDrawerProps) {
  const { run, onClose, onApprove, onReject, actionBusy = null, actionError = null } = props;
  const r = run?.run ?? null;

  return (
    <Drawer
      open={run !== null}
      onClose={onClose}
      placement="bottom"
      title={r ? `Run #${r.id}` : 'Run'}
      badge={
        <Badge variant="outline" tone={r ? runTone(r.status) : 'neutral'}>
          {r?.status ?? 'run'}
        </Badge>
      }
      height="78vh"
    >
      <RunDetailContent
        run={run}
        onApprove={onApprove}
        onReject={onReject}
        actionBusy={actionBusy}
        actionError={actionError}
      />
    </Drawer>
  );
}

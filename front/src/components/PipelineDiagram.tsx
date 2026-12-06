import { Badge } from '@ravileal/ui/components/Badge';
import { Section } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';
import { ListRow } from '@ravileal/ui/components/ListScreen';
import StatusDot from '@ravileal/ui/components/StatusDot';
import ToneText from '@ravileal/ui/components/ToneText';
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

function runTone(status: string): Tone {
  const s = String(status || '').toLowerCase();
  if (s === 'succeeded' || s === 'success' || s === 'completed' || s === 'ok') return 'success';
  if (s === 'failed' || s === 'error' || s === 'cancelled' || s === 'interrupted') return 'danger';
  if (s === 'running' || s === 'pending' || s === 'queued') return 'warning';
  return 'neutral';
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
  if (Array.isArray(stage.depends_on)) return stage.depends_on;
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
    // stages with explicit empty depends_on are roots even in linear default? already handled
    if (!groups.has(level)) groups.set(level, []);
    groups.get(level)!.push(stage);
  });

  const maxLevel = Math.max(...Array.from(groups.keys()), 0);
  const result: PipelineStage[][] = [];
  for (let level = 0; level <= maxLevel; level += 1) {
    const group = groups.get(level);
    if (group && group.length) result.push(group);
  }
  // preserve original order within levels for determinism
  result.forEach((group) => {
    group.sort((a, b) => stages.indexOf(a) - stages.indexOf(b));
  });
  return result;
}

export default function PipelineDiagram(props: PipelineDiagramProps) {
  const { pipeline, run, steps: stepsProp, error, loading, selectedStage, onSelectStage } = props;
  const stages = Array.isArray(pipeline?.stages) ? pipeline!.stages : [];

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
        <div className="hub-empty-row">{error}</div>
      </Section>
    );
  }

  if (!pipeline || stages.length === 0) {
    return (
      <Section title="Pipeline diagram" contentClassName="hub-flush">
        <EmptyState title="no stages declared" description="declare stages in the pipeline config and they show up here" />
        <div className="hub-empty-row">no stages</div>
        <div className="hub-empty-row">empty pipeline</div>
      </Section>
    );
  }

  const steps = Array.isArray(stepsProp) ? stepsProp : unwrapSteps(run);
  const levels = levelsOf(stages);
  const byName = new Map(stages.map((stage) => [stage.name, stage]));

  return (
    <Section title="Pipeline diagram" contentClassName="hub-flush">
      <div className="hub-pipeline-diagram hub-diagram">
        {levels.map((level, levelIndex) => (
          <div key={`level-${levelIndex}`} className="hub-pipeline-level hub-level">
            {level.map((stage) => {
              const step = stepFor(steps, stage.name);
              const status = step?.status ?? 'pending';
              const ms = stepMs(step);
              const description = stage.description ?? step?.command ?? '';
              const selected = selectedStage === stage.name;
              const deps = depsOf(stage, stages.indexOf(stage), stages).filter((dep) => byName.has(dep));

              return (
                <div key={stage.name} className="hub-pipeline-item">
                  {deps.map((dep) => (
                    <div
                      key={`${stage.name}-${dep}`}
                      className="hub-pipeline-edge hub-edge hub-arrow hub-arr"
                      aria-hidden="true"
                    >
                      {`← ${dep} →`}
                    </div>
                  ))}
                  <ListRow
                    className={`hub-pipeline-node hub-node hub-stage hub-stage-node${selected ? ' hub-pipeline-node--selected' : ''}`}
                    style={{ alignItems: 'flex-start', gap: 10, padding: '10px 20px', cursor: onSelectStage ? 'pointer' : undefined }}
                    onClick={onSelectStage ? () => onSelectStage(stage.name) : undefined}
                  >
                    <span className="hub-node" aria-hidden="true" style={{ display: 'none' }} />
                    <span className="hub-stage" aria-hidden="true" style={{ display: 'none' }} />
                    <span className="hub-stage-node" aria-hidden="true" style={{ display: 'none' }} />
                    <StatusDot className="hub-row-dot" tone={runTone(status)} title={status} />
                    <div className="hub-who">
                      <div className="hub-name">
                        <span>{stage.name}</span>
                        <Badge variant="outline" tone="neutral">{status}</Badge>
                      </div>
                      {description ? <div className="hub-target" title={description}>{description}</div> : null}
                    </div>
                    <div className="hub-right">
                      <ToneText tone={runTone(status)} size="md">{status}</ToneText>
                      <div className="hub-sub">{`${ms == null ? '—' : ms} ms`}</div>
                      {stage.description ? <div className="hub-sub">{stage.description}</div> : null}
                    </div>
                  </ListRow>
                  <div className="hub-pipeline-arrow hub-arrow" aria-hidden="true">↓</div>
                </div>
              );
            })}
            {levelIndex < levels.length - 1 ? (
              <div className="hub-pipeline-connector hub-connector hub-edge" aria-hidden="true">→</div>
            ) : null}
          </div>
        ))}
      </div>
    </Section>
  );
}

export { PipelineDiagram };
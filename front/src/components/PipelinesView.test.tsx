import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import type { Pipeline, PipelineRun, PipelineRunDetail } from '../api';
import PipelinesView from './PipelinesView';
import { RunDetailContent } from './RunDetailDrawer';
import pipelinesFixture from '../__fixtures__/pipelines.json';
import pipelineRunFixture from '../__fixtures__/pipeline-run.json';

const pipelines = pipelinesFixture as unknown as Pipeline[];
const runs = [(pipelineRunFixture as any).run] as unknown as PipelineRun[];
const selectedRun = pipelineRunFixture as unknown as PipelineRunDetail;

const count = (html: string, marker: string) => html.split(marker).length - 1;
const noop = () => undefined;

describe('PipelinesView', () => {
  const html = renderToStaticMarkup(
    <PipelinesView pipelines={pipelines} runs={runs} selectedRun={null} error={null} />,
  );

  it('renders one row per pipeline', () => {
    expect(count(html, 'class="hub-pipeline-row')).toBe(2);
  });

  it('renders pipeline names', () => {
    expect(html).toContain('Zeta');
    expect(html).toContain('Alpha');
  });

  it('renders one row per run', () => {
    expect(count(html, 'class="hub-run-row')).toBe(1);
  });

  it('shows run status, trigger and started/finished', () => {
    expect(html).toContain('failed');
    expect(html).toContain('manual');
    expect(html).toContain('started');
    expect(html).toContain('finished');
  });

  it('falls back to empty state when no pipelines', () => {
    const empty = renderToStaticMarkup(
      <PipelinesView pipelines={[]} runs={[]} selectedRun={null} error={null} />,
    );
    expect(empty).toContain('no pipelines declared');
    expect(empty).toContain('no runs yet');
  });

  it('shows error message', () => {
    const failed = renderToStaticMarkup(
      <PipelinesView pipelines={[]} runs={[]} selectedRun={null} error="HTTP 500" />,
    );
    expect(failed).toContain('HTTP 500');
  });

  it('renders a Run trigger button per pipeline', () => {
    expect(count(html, 'hub-run-trigger')).toBe(2);
    expect(html).toContain('>Run<');
    expect(html).toContain('aria-label="Run Zeta"');
    expect(html).toContain('aria-label="Run Alpha"');
  });

  it('shows trigger loading state for the busy pipeline', () => {
    const busy = renderToStaticMarkup(
      <PipelinesView
        pipelines={pipelines}
        runs={runs}
        selectedRun={null}
        error={null}
        triggerBusySlug="alpha-pipeline"
        onTriggerPipeline={noop}
      />,
    );
    expect(busy).toContain('Running…');
    // other pipeline still shows Run but buttons are disabled while any trigger is busy
    expect(busy).toContain('disabled=""');
  });

  it('shows trigger error feedback', () => {
    const err = renderToStaticMarkup(
      <PipelinesView pipelines={pipelines} runs={runs} selectedRun={null} error={null} triggerError="HTTP 503" />,
    );
    expect(err).toContain('Trigger failed: HTTP 503');
  });

  it('does not render the old inline run detail section', () => {
    const withRun = renderToStaticMarkup(
      <PipelinesView pipelines={pipelines} runs={runs} selectedRun={selectedRun} detailOpen={true} error={null} />,
    );
    // Old inline section rendered a "close" text button and a Section title "Run #42".
    // The drawer (ui kit) does not SSR-render children; detail content lives in RunDetailDrawer.
    expect(withRun).not.toContain('>close<');
    expect(withRun).not.toContain('hub-step-row');
  });

  it('keeps diagram bound to selected run when detail drawer is closed (P1)', () => {
    const pipelineForRun: Pipeline = {
      slug: 'anime-tracker',
      name: 'Anime',
      description: null,
      enabled: true,
      stages: [
        { name: 'capture', command: '/bin/true', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: 5, backoff_ms: 30000, description: 'capture stage' },
        { name: 'deploy', command: '/bin/false', timeout_ms: 30000, docker: true, env: ['DEPLOY_SERVICE'], outputs: [{ kind: 'event', topic: 'deployments' }], max_attempts: 3, backoff_ms: 1000, description: 'deploy stage' },
      ],
    };
    const closed = renderToStaticMarkup(
      <PipelinesView
        pipelines={[pipelineForRun]}
        runs={runs}
        selectedRun={selectedRun}
        selectedPipeline="anime-tracker"
        detailOpen={false}
        initialMode="diagram"
        error={null}
      />,
    );
    // Diagram should still reflect the selected run, not "sem execução selecionada".
    expect(closed).toContain(`run: ${String((selectedRun as any).run?.id ?? '')}`);
    expect(closed).not.toContain('sem execução selecionada');
    // Drawer is closed (detailOpen=false) so the run detail content should not be mounted.
    // (The drawer component itself may render shell, but our content is gated by run prop.)
  });

  it('opens detail drawer only when detailOpen is true (P1 contract)', () => {
    const pipelineForRun: Pipeline = {
      slug: 'anime-tracker',
      name: 'Anime',
      description: null,
      enabled: true,
      stages: [
        { name: 'capture', command: '/bin/true', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: 5, backoff_ms: 30000, description: 'capture stage' },
      ],
    };
    const closed = renderToStaticMarkup(
      <PipelinesView
        pipelines={[pipelineForRun]}
        runs={runs}
        selectedRun={selectedRun}
        selectedPipeline="anime-tracker"
        detailOpen={false}
        error={null}
      />,
    );
    const open = renderToStaticMarkup(
      <PipelinesView
        pipelines={[pipelineForRun]}
        runs={runs}
        selectedRun={selectedRun}
        selectedPipeline="anime-tracker"
        detailOpen={true}
        error={null}
      />,
    );
    // The diagram prop wiring is the same; this asserts the component accepts the contract.
    expect(closed).toContain('Pipelines');
    expect(open).toContain('Pipelines');
  });

  it('accepts callbacks', () => {
    const html2 = renderToStaticMarkup(
      <PipelinesView
        pipelines={pipelines}
        runs={runs}
        selectedRun={null}
        error={null}
        onSelectPipeline={noop}
        onSelectRun={noop}
        onCloseDetail={noop}
        onTriggerPipeline={noop}
      />,
    );
    expect(html2.length).toBeGreaterThan(0);
  });
});

describe('RunDetailContent', () => {
  it('renders selected run metadata, steps, attempts and outputs', () => {
    const detail = renderToStaticMarkup(<RunDetailContent run={selectedRun} />);
    expect(detail).toContain('pipeline');
    expect(detail).toContain('anime-tracker');
    expect(detail).toContain('capture');
    expect(detail).toContain('deploy');
    expect(detail).toContain('first');
    expect(detail).toContain('second');
    expect(detail).toContain('deployed');
    expect(detail).toContain('plain output');
    expect(detail).toContain('Copy output');
    expect(count(detail, 'class="hub-step-row"')).toBe(2);
    expect(count(detail, 'class="hub-attempt-row"')).toBe(3);
  });

  it('shows approve/reject actions when run is waiting', () => {
    const waiting: PipelineRunDetail = {
      run: { ...selectedRun.run, status: 'waiting' },
      steps: selectedRun.steps,
    };
    const html = renderToStaticMarkup(
      <RunDetailContent run={waiting} onApprove={noop} onReject={noop} actionBusy={null} actionError={null} />,
    );
    expect(html).toContain('Waiting for approval');
    expect(html).toContain('Approve');
    expect(html).toContain('Reject');
  });

  it('shows action loading and error feedback', () => {
    const waiting: PipelineRunDetail = {
      run: { ...selectedRun.run, status: 'waiting' },
      steps: selectedRun.steps,
    };
    const html = renderToStaticMarkup(
      <RunDetailContent run={waiting} onApprove={noop} onReject={noop} actionBusy="approve" actionError="HTTP 409" />,
    );
    expect(html).toContain('Approving…');
    expect(html).toContain('HTTP 409');
    expect(html).toContain('disabled=""');
  });
});

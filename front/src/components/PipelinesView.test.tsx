import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import type { Pipeline, PipelineRun, PipelineRunDetail } from '../api';
import PipelinesView from './PipelinesView';
import pipelinesFixture from '../__fixtures__/pipelines.json';
import pipelineRunFixture from '../__fixtures__/pipeline-run.json';

const pipelines = pipelinesFixture as unknown as Pipeline[];
const runs = [ (pipelineRunFixture as any).run ] as unknown as PipelineRun[];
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

  it('renders selected run detail with steps and attempts and output tails', () => {
    const detail = renderToStaticMarkup(
      <PipelinesView pipelines={pipelines} runs={runs} selectedRun={selectedRun} error={null} />,
    );
    expect(detail).toContain('capture');
    expect(detail).toContain('deploy');
    expect(detail).toContain('first');
    expect(detail).toContain('second');
    expect(detail).toContain('deployed');
    expect(count(detail, 'class="hub-step-row')).toBe(2);
    expect(count(detail, 'class="hub-attempt-row')).toBe(3);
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
      />,
    );
    expect(html2.length).toBeGreaterThan(0);
  });
});
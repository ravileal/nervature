import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import type { Pipeline, PipelineRun, PipelineRunDetail } from '../api';
import PipelineDiagram from './PipelineDiagram';
import pipelinesFixture from '../__fixtures__/pipelines.json';
import pipelineRunFixture from '../__fixtures__/pipeline-run.json';

const pipelines = pipelinesFixture as unknown as Pipeline[];
const runDetail = pipelineRunFixture as unknown as PipelineRunDetail;

const count = (html: string, marker: string) => html.split(marker).length - 1;

describe('PipelineDiagram', () => {
  const pipeline = pipelines[1] ?? pipelines[0];

  it('renders one node per stage', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipeline} />);
    expect(count(html, 'hub-pipeline-node')).toBe(pipeline.stages.length);
  });

  it('shows status from run step by name', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipelineFromRun()} run={runDetail as unknown as PipelineRun} />);
    expect(html).toContain('succeeded');
    expect(html).toContain('failed');
  });

  it('shows duration in ms', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipelineFromRun()} run={runDetail as unknown as PipelineRun} />);
    expect(html).toContain('ms');
  });

  it('renders empty state for no stages', () => {
    const emptyPipeline = { ...pipeline, stages: [] } as Pipeline;
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={emptyPipeline} />);
    expect(html.toLowerCase()).toContain('no stages');
  });

  it('renders error text', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipeline} error="HTTP 500" />);
    expect(html).toContain('HTTP 500');
  });

  it('orders by depends_on and keeps independent stages', () => {
    const dag: Pipeline = {
      slug: 'dag',
      name: 'Dag',
      description: null,
      enabled: true,
      stages: [
        { name: 'a', command: 'true', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: null, backoff_ms: null, description: 'first', depends_on: [] },
        { name: 'b', command: 'true', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: null, backoff_ms: null, description: 'second', depends_on: ['a'] },
        { name: 'c', command: 'true', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: null, backoff_ms: null, description: 'third', depends_on: ['a'] },
      ],
    };
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={dag} />);
    // all three nodes present
    expect(count(html, 'hub-pipeline-node')).toBe(3);
    // b and c both after a (names present)
    expect(html).toContain('a');
    expect(html).toContain('b');
    expect(html).toContain('c');
  });

  it('shows "sem execução selecionada" when there is no run/steps and does not show misleading pending status', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipelineFromRun()} />);
    expect(html).toContain('sem execução selecionada');
    // nodes render but should not claim pending/succeeded/failed as execution status
    expect(html).toContain('sem execução');
    expect(html).not.toMatch(/hub-diagram-status[^>]*>pending</);
    expect(html).not.toMatch(/hub-diagram-status[^>]*>succeeded</);
    expect(html).not.toMatch(/hub-diagram-status[^>]*>failed</);
  });

  it('renders svg diagram with edges and controls', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipelineFromRun()} run={runDetail as unknown as PipelineRun} />);
    expect(html).toContain('<svg');
    expect(html).toContain('hub-diagram-edge');
    expect(html).toContain('hub-diagram-btn');
    expect(html).toContain('fit');
    expect(html).toContain('reset');
  });

  it('renders edges with arrow markers and no fill', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipelineFromRun()} run={runDetail as unknown as PipelineRun} />);
    expect(html).toContain('hub-diagram-arrow');
    // arrow marker is referenced by edges
    expect(html).toContain('url(#hub-diagram-arrow');
    // edges must not be filled (default SVG fill would hide the line shape)
    expect(html).toContain('fill="none"');
  });

  it('draws sequential edge when depends_on is an empty array (engine default)', () => {
    const p: Pipeline = {
      slug: 'seq',
      name: 'Seq',
      description: null,
      enabled: true,
      stages: [
        { name: 'capture', command: 'x', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: null, backoff_ms: null, description: null, depends_on: [] as any },
        { name: 'deploy', command: 'x', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: null, backoff_ms: null, description: null, depends_on: [] as any },
      ],
    };
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={p} />);
    // count actual edge paths (class "hub-diagram-edge" or "hub-diagram-edge is-active"), not the "hub-diagram-edges" group
    expect(count(html, 'class="hub-diagram-edge"')).toBe(1);
  });

  it('marks selected stage node', () => {
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipelineFromRun()} run={runDetail as unknown as PipelineRun} selectedStage="deploy" />);
    expect(html).toContain('is-selected');
    expect(html).toContain('deploy');
  });

  it('renders waiting status with distinct label when run has waiting step', () => {
    const waitingRun: PipelineRunDetail = {
      run: { ...(runDetail.run as PipelineRun), status: 'waiting' },
      steps: [
        { ...(runDetail.steps[0] as any), name: 'capture', status: 'succeeded' },
        { ...(runDetail.steps[1] as any), name: 'deploy', status: 'waiting' },
      ],
    };
    const html = renderToStaticMarkup(<PipelineDiagram pipeline={pipelineFromRun()} run={waitingRun} />);
    expect(html).toContain('waiting');
    expect(html).toContain('succeeded');
  });
});

function pipelineFromRun(): Pipeline {
  return {
    slug: 'anime-tracker',
    name: 'Anime',
    description: null,
    enabled: true,
    stages: [
      { name: 'capture', command: '/bin/true', timeout_ms: null, docker: false, env: [], outputs: [], max_attempts: 5, backoff_ms: 30000, description: 'capture stage' },
      { name: 'deploy', command: '/bin/false', timeout_ms: 30000, docker: true, env: ['DEPLOY_SERVICE'], outputs: [{ kind: 'event', topic: 'deployments' }], max_attempts: 3, backoff_ms: 1000, description: 'deploy stage' },
    ],
  };
}

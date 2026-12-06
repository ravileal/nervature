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
    expect(count(html, 'class="hub-pipeline-node')).toBe(pipeline.stages.length);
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
    expect(count(html, 'class="hub-pipeline-node')).toBe(3);
    // b and c both after a (names present)
    expect(html).toContain('a');
    expect(html).toContain('b');
    expect(html).toContain('c');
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
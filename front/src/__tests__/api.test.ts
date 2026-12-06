import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';

import type { Pipeline, PipelineRunDetail } from '../api';
import {
  fetchPipelines,
  fetchPipelineRuns,
  fetchPipelineRun,
  normalizeStages,
  normalizePipeline,
  pipelineRunsUrl,
  pipelineRunUrl,
  pipelinesUrl,
} from '../api';
import pipelinesFixture from '../__fixtures__/pipelines.json';
import pipelineRunFixture from '../__fixtures__/pipeline-run.json';

describe('pipeline fixtures', () => {
  it('parses pipelines fixture as Pipeline[]', () => {
    const data = pipelinesFixture as unknown as Pipeline[];
    expect(Array.isArray(data)).toBe(true);
    expect(data).toHaveLength(2);
    expect(data[0].slug).toBe('zeta-pipeline');
    expect(data[0].stages).toHaveLength(1);
    expect(data[1].enabled).toBe(true);
  });

  it('parses pipeline-run fixture as detail', () => {
    const data = pipelineRunFixture as unknown as PipelineRunDetail;
    expect(data.run.id).toBe(42);
    expect(data.run.status).toBe('failed');
    expect(data.steps).toHaveLength(2);
    const attempt = data.steps[0].attempts[0];
    expect(attempt.output).toBe('first');
  });

  it('normalizes stages that arrive as a JSON string', () => {
    const stages = normalizeStages(
      '[{"name":"x","command":"/bin/true","docker":false,"env":[],"outputs":[],"max_attempts":null,"backoff_ms":null,"timeout_ms":null}]',
    );
    expect(stages).toHaveLength(1);
    expect(stages[0].name).toBe('x');
    const p = normalizePipeline({ slug: 's', name: 'n', stages: '[]', enabled: 1 });
    expect(p.stages).toEqual([]);
    expect(p.enabled).toBe(true);
  });

  it('returns [] for malformed stages', () => {
    expect(normalizeStages('not json')).toEqual([]);
    expect(normalizeStages(null)).toEqual([]);
  });
});

describe('pipeline url builders', () => {
  it('builds pipelines url', () => {
    expect(pipelinesUrl()).toBe('pipelines');
  });

  it('builds runs url with limite param', () => {
    expect(pipelineRunsUrl('anime-tracker', 50)).toBe('pipelines/anime-tracker/runs?limite=50');
  });

  it('encodes slug', () => {
    expect(pipelineRunsUrl('a b', 10)).toBe('pipelines/a%20b/runs?limite=10');
  });

  it('builds run url', () => {
    expect(pipelineRunUrl(42)).toBe('pipeline-runs/42');
  });
});

describe('pipeline fetchers', () => {
  const originalFetch = (globalThis as any).fetch;
  beforeEach(() => {
    (globalThis as any).fetch = vi.fn();
  });
  afterEach(() => {
    (globalThis as any).fetch = originalFetch;
  });

  it('fetchPipelines calls correct url and parses', async () => {
    ((globalThis as any).fetch as any).mockResolvedValue({
      ok: true,
      json: async () => pipelinesFixture,
    });
    const data = await fetchPipelines();
    expect((globalThis as any).fetch).toHaveBeenCalledWith('pipelines', { cache: 'no-store' });
    expect(data).toHaveLength(2);
    expect(data[0].stages).toHaveLength(1);
  });

  it('fetchPipelineRuns sends limite and parses', async () => {
    ((globalThis as any).fetch as any).mockResolvedValue({
      ok: true,
      json: async () => pipelineRunFixture.run ? [pipelineRunFixture.run] : [],
    });
    const data = await fetchPipelineRuns('anime-tracker', 25);
    expect((globalThis as any).fetch).toHaveBeenCalledWith('pipelines/anime-tracker/runs?limite=25', { cache: 'no-store' });
    expect(Array.isArray(data)).toBe(true);
  });

  it('fetchPipelineRun calls correct url', async () => {
    ((globalThis as any).fetch as any).mockResolvedValue({
      ok: true,
      json: async () => pipelineRunFixture,
    });
    const data = await fetchPipelineRun(42);
    expect((globalThis as any).fetch).toHaveBeenCalledWith('pipeline-runs/42', { cache: 'no-store' });
    expect(data.run.id).toBe(42);
  });

  it('handles 404', async () => {
    ((globalThis as any).fetch as any).mockResolvedValue({ ok: false, status: 404 });
    await expect(fetchPipelines()).rejects.toThrow('HTTP 404');
  });

  it('handles error on runs', async () => {
    ((globalThis as any).fetch as any).mockResolvedValue({ ok: false, status: 500 });
    await expect(fetchPipelineRuns('x', 1)).rejects.toThrow('HTTP 500');
  });

  it('handles 404 on run detail', async () => {
    ((globalThis as any).fetch as any).mockResolvedValue({ ok: false, status: 404 });
    await expect(fetchPipelineRun(999)).rejects.toThrow('HTTP 404');
  });
});

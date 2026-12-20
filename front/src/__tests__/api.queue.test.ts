// Contract tests for the queue reads (spec 51): the URLs and the parsing of
// `GET /pipeline-queue` and `GET /pipeline-events` against the fixtures that
// mirror the Rust serializers (`queue_pipeline_json`, `queue_run_json`,
// `queue_lock_json`, `PipelineEvent`). The live hub of this branch did not
// expose the routes yet (not deployed), so the fixtures were transcribed from
// the committed serializer field by field.

import { afterEach, describe, expect, it, vi } from 'vitest';

import {
  fetchPipelineEvents,
  fetchPipelineQueue,
  pipelineEventsUrl,
  pipelineQueueUrl,
  type PipelineEventsPage,
  type PipelineQueue,
} from '../api';
import queueFixture from '../__fixtures__/pipeline-queue.json';
import eventsFixture from '../__fixtures__/pipeline-events.json';

const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
  vi.restoreAllMocks();
});

describe('queue urls', () => {
  it('pipelineQueueUrl is the relative read the hub serves', () => {
    expect(pipelineQueueUrl()).toBe('pipeline-queue');
  });

  it('pipelineEventsUrl encodes limit and filters', () => {
    expect(pipelineEventsUrl()).toBe('pipeline-events');
    expect(pipelineEventsUrl({ limit: 50 })).toBe('pipeline-events?limit=50');
    expect(pipelineEventsUrl({ limit: 20, pipeline: 'anime-tracker', status: 'waiting_lock' })).toBe(
      'pipeline-events?limit=20&pipeline=anime-tracker&status=waiting_lock',
    );
    expect(pipelineEventsUrl({ since: 905 })).toBe('pipeline-events?since=905');
    expect(pipelineEventsUrl({ pipeline: 'a b' })).toBe('pipeline-events?pipeline=a%20b');
  });
});

describe('fetchPipelineQueue', () => {
  it('GETs pipeline-queue with no-store and returns the payload', async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => queueFixture,
    });
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const queue = (await fetchPipelineQueue()) as PipelineQueue;

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe('pipeline-queue');
    expect(init.cache).toBe('no-store');
    expect(queue.pipelines).toHaveLength(2);
    expect(queue.runs).toHaveLength(3);
    expect(queue.locks).toHaveLength(1);
    // The run summary keeps the queue-view contract keys.
    const waiting = queue.runs.find((run) => run.status === 'waiting_lock');
    expect(waiting?.pipeline).toBe('anime-tracker');
    expect(waiting?.waiting_reason).toContain('deploy-anime2');
    expect(waiting?.blocked_on).toEqual({
      resources: [
        { resource: 'deploy-anime2', run_id: 40, pipeline: 'anime-tracker', expires_at: '2026-12-19T20:58:00Z' },
      ],
    });
    const lock = queue.locks[0];
    expect(lock.resource).toBe('deploy-anime2');
    expect(lock.run_id).toBe(40);
    expect(lock.expires_at).toBe('2026-12-19T20:58:00Z');
    expect(lock.renewed_at).toBe('2026-12-19T20:50:12Z');
  });

  it('throws on non-ok response', async () => {
    globalThis.fetch = vi
      .fn()
      .mockResolvedValue({ ok: false, status: 500, json: async () => ({}) }) as unknown as typeof fetch;
    await expect(fetchPipelineQueue()).rejects.toThrow('HTTP 500');
  });
});

describe('fetchPipelineEvents', () => {
  it('GETs pipeline-events and returns the page shape', async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => eventsFixture,
    });
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const page = (await fetchPipelineEvents({ limit: 50 })) as PipelineEventsPage;

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url] = fetchMock.mock.calls[0] as [string];
    expect(url).toBe('pipeline-events?limit=50');
    expect(page.events).toHaveLength(5);
    expect(page.next_since).toBe(905);
    expect(page.has_more).toBe(false);
    // `type` survives the trip (it is a Rust keyword, not a JS one).
    expect(page.events[0].type).toBe('pipeline.trigger');
    // `blocked_on` is absent on most events and present on the blocked one.
    expect('blocked_on' in page.events[0]).toBe(false);
    expect(page.events[2].blocked_on).toEqual({
      resources: [
        { resource: 'deploy-anime2', run_id: 40, pipeline: 'anime-tracker', expires_at: '2026-12-19T20:58:00Z' },
      ],
    });
  });

  it('throws on non-ok response', async () => {
    globalThis.fetch = vi
      .fn()
      .mockResolvedValue({ ok: false, status: 503, json: async () => ({}) }) as unknown as typeof fetch;
    await expect(fetchPipelineEvents()).rejects.toThrow('HTTP 503');
  });
});
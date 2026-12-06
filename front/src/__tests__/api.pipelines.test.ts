import { afterEach, describe, expect, it, vi } from 'vitest';

import { triggerPipeline, triggeredRunId } from '../api';

describe('triggeredRunId', () => {
  it('extracts id from common response shapes', () => {
    expect(triggeredRunId({ id: 7 })).toBe(7);
    expect(triggeredRunId({ run_id: '8' })).toBe('8');
    expect(triggeredRunId({ run: { id: 9 } })).toBe(9);
    expect(triggeredRunId({})).toBeNull();
    expect(triggeredRunId(null)).toBeNull();
  });
});

describe('triggerPipeline', () => {
  const originalFetch = globalThis.fetch;

  afterEach(() => {
    globalThis.fetch = originalFetch;
    vi.restoreAllMocks();
  });

  it('POSTs to the pipeline run endpoint and returns JSON', async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({ id: 123 }),
    });
    globalThis.fetch = fetchMock as unknown as typeof fetch;

    const res = await triggerPipeline('anime-tracker');

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe('pipelines/anime-tracker/run');
    expect(init.method).toBe('POST');
    expect(init.headers).toEqual({ 'content-type': 'application/json' });
    expect(init.body).toBe('{}');
    expect(res).toEqual({ id: 123 });
  });

  it('throws on non-ok response', async () => {
    const fetchMock = vi.fn().mockResolvedValue({ ok: false, status: 500, json: async () => ({}) });
    globalThis.fetch = fetchMock as unknown as typeof fetch;
    await expect(triggerPipeline('x')).rejects.toThrow('HTTP 500');
  });
});

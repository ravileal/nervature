// @vitest-environment jsdom
//
// MeshView is self-contained (it fetches on mount and polls every 10 s), so
// these tests mount it for real and drive it through a mocked `fetch` routed
// by URL, exactly like the shapes `src/api_mesh.rs` serialises. The states
// are measured ANTES / DURANTE / DEPOIS: the loading line is present (and the
// identity absent) while the request is in flight, then gone once it lands.

import { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { MeshGroupDiscovery, MeshIdentity, MeshPeer, MeshRegistryEntry, MeshRevision, MeshStatus, MeshSubscription } from '../api';
import MeshView from './MeshView';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

// jsdom may not expose a usable global `localStorage` (opaque origin); the
// component only touches it through try/catch, so an in-memory stub is a
// faithful stand-in for the token tests below.
function ensureLocalStorage(): void {
  try {
    const real = window.localStorage;
    if (!real) throw new Error('missing');
    real.setItem('__mesh_test__', '1');
    real.removeItem('__mesh_test__');
    globalThis.localStorage = real;
  } catch {
    const store = new Map<string, string>();
    globalThis.localStorage = {
      getItem: (key: string) => (store.has(key) ? (store.get(key) as string) : null),
      setItem: (key: string, value: string) => {
        store.set(key, String(value));
      },
      removeItem: (key: string) => {
        store.delete(key);
      },
      clear: () => {
        store.clear();
      },
      key: (index: number) => [...store.keys()][index] ?? null,
      get length() {
        return store.size;
      },
    } as Storage;
  }
}
ensureLocalStorage();

const identity: MeshIdentity = {
  node_id: 'node-1',
  name: 'alpha-hub',
  namespace: 'home',
  public_key: 'pubkey-0123456789abcdef0123456789',
  app_version: '1.2.3',
  schema_version: 3,
  mesh_schema_version: 3,
};

const peer: MeshPeer = {
  node_id: 'peer-1',
  name: 'beta-hub',
  namespace: 'home',
  base_url: 'https://beta.example',
  public_key: 'peerkey-0123456789abcdef',
  app_version: '1.2.3',
  schema_version: 3,
  trust: 'pending',
  last_seen_at: new Date().toISOString(),
  last_error: null,
  created_at: '2026-01-01T00:00:00Z',
  updated_at: '2026-01-01T00:00:00Z',
};

const subscription: MeshSubscription = {
  namespace: 'movies',
  mode: 'observe',
  created_at: '2026-01-01T00:00:00Z',
  updated_at: '2026-01-01T00:00:00Z',
};

const revision: MeshRevision = {
  revision_id: 'rev-001',
  namespace: 'movies',
  author_node_id: 'peer-1',
  prev_hash: '',
  body_hash: 'hash-1',
  manifest: { namespace: 'movies' },
  schema_version: 3,
  app_version: '1.2.3',
  signature: 'sig-1',
  status: 'conflict',
  created_at: '2026-01-02T00:00:00Z',
};

const conflict: MeshRevision = { ...revision, revision_id: 'rev-conflict', status: 'conflict' };

const registryEntry: MeshRegistryEntry = {
  node_id: 'manual-1',
  name: 'gamma-hub',
  namespace: 'lab',
  base_url: 'https://gamma.example',
  pid: 0,
  started_at: '2026-01-01T00:00:00Z',
  port: 443,
};

const groupDiscovery: MeshGroupDiscovery = {
  group_id: 'host-1',
  leader: { node_id: 'node-1', name: 'alpha-hub', public_url: 'https://alpha.example' },
  epoch: 2,
  self_node_id: 'node-1',
  state: 'leader',
  members: [
    {
      node_id: 'node-1',
      name: 'alpha-hub',
      namespace: 'home',
      public_url: 'https://alpha.example',
      priority: 10,
      role: 'leader',
      state: 'leader',
      epoch: 2,
      responsibilities: {
        topics: ['movies'],
        activities: [{ slug: 'tick', next_run_at: '2026-12-07T01:00:00Z' }],
        pipelines: ['pipe-a'],
      },
      last_seen_at: new Date().toISOString(),
    },
    {
      node_id: 'peer-1',
      name: 'beta-hub',
      namespace: 'home',
      public_url: 'https://beta.example',
      priority: 100,
      role: 'member',
      state: 'idle',
      epoch: 2,
      responsibilities: { topics: [], activities: [], pipelines: [] },
      last_seen_at: new Date().toISOString(),
    },
  ],
  pending: [],
};

function statusBody(overrides: Partial<MeshStatus> = {}): MeshStatus {
  return {
    node: identity,
    peers: [peer],
    subscriptions: [subscription],
    sync_states: [
      {
        peer_node_id: 'peer-1',
        namespace: 'movies',
        last_seen_revision_id: 'rev-001',
        last_sync_at: new Date().toISOString(),
        status: 'ok',
        detail: null,
      },
    ],
    heads: [{ namespace: 'movies', revision_id: 'rev-001' }],
    conflicts: [conflict],
    schema_supported: 3,
    ...overrides,
  };
}

type MockResponse = { ok: boolean; status: number; json: () => Promise<unknown> };

function jsonRes(body: unknown, status = 200): MockResponse {
  return { ok: status >= 200 && status < 300, status, json: async () => body };
}

type Handler = (url: string, init: RequestInit | undefined) => MockResponse | Promise<MockResponse>;

function router(handlers: Record<string, Handler>): typeof fetch {
  const fn = vi.fn(async (url: string, init?: RequestInit) => {
    const method = (init?.method ?? 'GET').toUpperCase();
    const handler = handlers[`${method} ${url}`] ?? handlers[url];
    if (handler) return handler(url, init);
    return jsonRes({ error: `no mock for ${method} ${url}` }, 404);
  });
  return fn as unknown as typeof fetch;
}

function enabledHandlers(overrides: Record<string, Handler> = {}): Record<string, Handler> {
  return {
    'mesh/identity': () => jsonRes(identity),
    'mesh/status': () => jsonRes(statusBody()),
    'mesh/peers': () => jsonRes([peer]),
    'mesh/subscriptions': () => jsonRes([subscription]),
    'mesh/registry/local': () => jsonRes([registryEntry]),
    'mesh/namespaces/movies/revisions': () => jsonRes([revision]),
    ...overrides,
  };
}

let container: HTMLDivElement;
let roots: Root[] = [];

async function flush(): Promise<void> {
  for (let i = 0; i < 5; i += 1) {
    // eslint-disable-next-line no-await-in-loop
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
  }
}

async function mount(): Promise<HTMLDivElement> {
  container = document.createElement('div');
  document.body.appendChild(container);
  const root = createRoot(container);
  roots.push(root);
  await act(async () => {
    root.render(<MeshView />);
  });
  await flush();
  return container;
}

function setValue(el: HTMLInputElement | HTMLSelectElement, value: string): void {
  const proto = el instanceof HTMLSelectElement ? HTMLSelectElement.prototype : HTMLInputElement.prototype;
  const setter = Object.getOwnPropertyDescriptor(proto, 'value')?.set;
  act(() => {
    setter?.call(el, value);
    el.dispatchEvent(new Event(el instanceof HTMLSelectElement ? 'change' : 'input', { bubbles: true }));
  });
}

function click(el: Element | null): void {
  expect(el, 'element to click exists').not.toBeNull();
  act(() => {
    (el as HTMLElement).dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
  });
}

function submitForm(form: HTMLFormElement | null): void {
  expect(form, 'form to submit exists').not.toBeNull();
  act(() => {
    form?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }));
  });
}

function byId(id: string): HTMLElement | null {
  return document.getElementById(id);
}

function buttonWithText(text: string, within?: ParentNode): HTMLButtonElement | null {
  const scope = within ?? document;
  return Array.from(scope.querySelectorAll('button')).find((b) => b.textContent?.trim() === text) ?? null;
}

function callsTo(fetchMock: unknown, method: string, url: string): Array<[string, RequestInit | undefined]> {
  const mock = fetchMock as unknown as { mock: { calls: Array<[string, RequestInit | undefined]> } };
  return mock.mock.calls.filter(
    ([u, init]) => u === url && (init?.method ?? 'GET').toUpperCase() === method,
  );
}

const originalFetch = globalThis.fetch;

beforeEach(() => {
  localStorage.clear();
});

afterEach(async () => {
  for (const root of roots) {
    // eslint-disable-next-line no-await-in-loop
    await act(async () => {
      root.unmount();
    });
  }
  roots = [];
  container?.remove();
  globalThis.fetch = originalFetch;
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('MeshView states', () => {
  it('shows loading (and not the identity) while identity is in flight, then the identity', async () => {
    let resolveIdentity!: (res: MockResponse) => void;
    const pending = new Promise<MockResponse>((resolve) => {
      resolveIdentity = resolve;
    });
    globalThis.fetch = router(enabledHandlers({ 'mesh/identity': () => pending }));

    container = document.createElement('div');
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    await act(async () => {
      root.render(<MeshView />);
    });

    // DURANTE: loading line present, identity data still absent.
    expect(container.textContent).toContain('Loading mesh identity…');
    expect(container.textContent).not.toContain('alpha-hub');

    await act(async () => {
      resolveIdentity(jsonRes(identity));
    });
    await flush();

    // DEPOIS: loading gone, identity present.
    expect(container.textContent).not.toContain('Loading mesh identity…');
    expect(container.textContent).toContain('alpha-hub');
  });

  it('renders the graceful "Mesh not enabled" state on identity 404, without peer data', async () => {
    globalThis.fetch = router({
      'mesh/identity': () => jsonRes({ error: 'mesh identity not found' }, 404),
    });

    const el = await mount();

    expect(el.textContent).toContain('Mesh not enabled');
    expect(el.textContent).not.toContain('beta-hub');
    expect(el.textContent).not.toContain('Loading mesh identity…');
  });

  it('shows the server error (not "not enabled") when identity fails with 500', async () => {
    globalThis.fetch = router({
      'mesh/identity': () => jsonRes({ error: 'boom-mesh' }, 500),
    });

    const el = await mount();

    expect(el.textContent).toContain('boom-mesh');
    expect(el.textContent).not.toContain('Mesh not enabled on this hub.');
  });

  it('renders identity, peers, subscription, heads, conflicts, sync states and registry from fixtures', async () => {
    globalThis.fetch = router(enabledHandlers());

    const el = await mount();

    // Identity card: every vanilla field, public key shortened with full key in title.
    expect(el.textContent).toContain('alpha-hub');
    expect(el.textContent).toContain('node-1');
    expect(el.textContent).toContain('home');
    expect(el.textContent).toContain('1.2.3');
    const shortKey = Array.from(el.querySelectorAll('span')).find((s) => s.title === identity.public_key);
    expect(shortKey?.textContent).toContain('pubkey-01');
    expect(shortKey?.textContent).not.toBe(identity.public_key);

    // Peers, subscriptions, heads, conflicts, sync states, registry.
    expect(el.textContent).toContain('beta-hub');
    expect(el.textContent).toContain('pending');
    expect(el.textContent).toContain('https://beta.example');
    expect(el.textContent).toContain('movies');
    expect(el.textContent).toContain('observe');
    expect(el.textContent).toContain('rev-001');
    expect(el.textContent).toContain('rev-conflict');
    expect(el.textContent).toContain('conflict');
    expect(el.textContent).toContain('Sync states');
    expect(el.textContent).toContain('gamma-hub');
    expect(el.textContent).toContain('https://gamma.example');
  });

  it('renders empty states when every list is empty', async () => {
    globalThis.fetch = router({
      'mesh/identity': () => jsonRes(identity),
      'mesh/status': () =>
        jsonRes({
          node: identity,
          peers: [],
          subscriptions: [],
          sync_states: [],
          heads: [],
          conflicts: [],
          schema_supported: 3,
        }),
      'mesh/peers': () => jsonRes([]),
      'mesh/subscriptions': () => jsonRes([]),
      'mesh/registry/local': () => jsonRes([]),
    });

    const el = await mount();

    expect(el.textContent).toContain('No peers known.');
    expect(el.textContent).toContain('No subscriptions.');
    expect(el.textContent).toContain('No local registry entries.');
    expect(el.textContent).toContain('No heads reported.');
    expect(el.textContent).toContain('No conflicts.');
    expect(el.textContent).not.toContain('beta-hub');
  });

  it('renders degraded peer rows (null last_seen/last_error, empty key) without crashing', async () => {
    const degraded: MeshPeer = {
      ...peer,
      trust: 'blocked',
      last_seen_at: null,
      last_error: null,
      public_key: '',
    };
    globalThis.fetch = router(enabledHandlers({ 'mesh/peers': () => jsonRes([degraded]) }));

    const el = await mount();

    expect(el.textContent).toContain('beta-hub');
    expect(el.textContent).toContain('blocked');
    expect(el.textContent).not.toContain('error:');
  });

  it('is deterministic: the same fixtures mounted twice produce the same text', async () => {
    globalThis.fetch = router(enabledHandlers());
    const first = (await mount()).textContent;
    await act(async () => {
      roots[roots.length - 1].unmount();
    });
    roots = [];
    const second = (await mount()).textContent;
    expect(second).toBe(first);
  });
});

describe('MeshView interactions', () => {
  it('add-peer submit POSTs to mesh/peers with the token header when localStorage has it', async () => {
    localStorage.setItem('hub.meshToken', 'secret123');
    const fetchMock = router(
      enabledHandlers({
        'POST mesh/peers': () => jsonRes({ ...peer, name: 'new-peer' }, 201),
      }),
    );
    globalThis.fetch = fetchMock;
    await mount();

    setValue(byId('mesh-peer-name') as HTMLInputElement, 'new-peer');
    setValue(byId('mesh-peer-url') as HTMLInputElement, 'https://new.example');
    setValue(byId('mesh-peer-ns') as HTMLInputElement, 'lab');
    setValue(byId('mesh-peer-key') as HTMLInputElement, 'newkey');
    submitForm(document.getElementById('mesh-add-peer') as HTMLFormElement);
    await flush();

    const posts = callsTo(fetchMock, 'POST', 'mesh/peers');
    expect(posts).toHaveLength(1);
    const [, init] = posts[0];
    expect(init?.headers).toMatchObject({
      Accept: 'application/json',
      'Content-Type': 'application/json',
      'X-Mesh-Token': 'secret123',
    });
    expect(JSON.parse(String(init?.body))).toEqual({
      name: 'new-peer',
      base_url: 'https://new.example',
      namespace: 'lab',
      public_key: 'newkey',
    });
    expect((byId('mesh-peer-name') as HTMLInputElement).value).toBe('');
  });

  it('add-peer without a stored token sends no X-Mesh-Token header', async () => {
    const fetchMock = router(
      enabledHandlers({ 'POST mesh/peers': () => jsonRes(peer, 201) }),
    );
    globalThis.fetch = fetchMock;
    await mount();

    setValue(byId('mesh-peer-name') as HTMLInputElement, 'new-peer');
    setValue(byId('mesh-peer-url') as HTMLInputElement, 'https://new.example');
    submitForm(document.getElementById('mesh-add-peer') as HTMLFormElement);
    await flush();

    const posts = callsTo(fetchMock, 'POST', 'mesh/peers');
    expect(posts).toHaveLength(1);
    const headers = posts[0][1]?.headers as Record<string, string>;
    expect(headers['X-Mesh-Token']).toBeUndefined();
    expect(JSON.parse(String(posts[0][1]?.body))).toEqual({
      name: 'new-peer',
      base_url: 'https://new.example',
    });
  });

  it('GET requests never carry the token, even when one is stored', async () => {
    localStorage.setItem('hub.meshToken', 'secret123');
    const fetchMock = router(enabledHandlers());
    globalThis.fetch = fetchMock;
    await mount();

    const getCalls = (fetchMock as unknown as { mock: { calls: Array<[string, RequestInit | undefined]> } }).mock.calls;
    const identityGet = getCalls.find(([u, init]) => u === 'mesh/identity' && (init?.method ?? 'GET') === 'GET');
    expect(identityGet).toBeTruthy();
    expect((identityGet?.[1]?.headers as Record<string, string> | undefined)?.['X-Mesh-Token']).toBeUndefined();
  });

  it('trust button PATCHes {trust:"trusted"} exactly once under a double click', async () => {
    localStorage.setItem('hub.meshToken', 'secret123');
    let resolvePatch!: (res: MockResponse) => void;
    const pending = new Promise<MockResponse>((resolve) => {
      resolvePatch = resolve;
    });
    const fetchMock = router(enabledHandlers({ 'PATCH mesh/peers/peer-1': () => pending }));
    globalThis.fetch = fetchMock;
    await mount();

    const trustBtn = buttonWithText('trust');
    click(trustBtn);
    click(buttonWithText('trust'));
    await act(async () => {
      resolvePatch(jsonRes({ ...peer, trust: 'trusted' }));
    });
    await flush();

    const patches = callsTo(fetchMock, 'PATCH', 'mesh/peers/peer-1');
    expect(patches).toHaveLength(1);
    expect(JSON.parse(String(patches[0][1]?.body))).toEqual({ trust: 'trusted' });
    expect(patches[0][1]?.headers).toMatchObject({ 'X-Mesh-Token': 'secret123' });
  });

  it('block button PATCHes {trust:"blocked"}', async () => {
    const fetchMock = router(
      enabledHandlers({ 'PATCH mesh/peers/peer-1': () => jsonRes({ ...peer, trust: 'blocked' }) }),
    );
    globalThis.fetch = fetchMock;
    await mount();

    click(buttonWithText('block'));
    await flush();

    const patches = callsTo(fetchMock, 'PATCH', 'mesh/peers/peer-1');
    expect(patches).toHaveLength(1);
    expect(JSON.parse(String(patches[0][1]?.body))).toEqual({ trust: 'blocked' });
  });

  it('changing a subscription select PUTs {mode} for that namespace', async () => {
    const fetchMock = router(
      enabledHandlers({
        'PUT mesh/subscriptions/movies': () => jsonRes({ ...subscription, mode: 'apply' }),
      }),
    );
    globalThis.fetch = fetchMock;
    await mount();

    const select = document.querySelector<HTMLSelectElement>('select[data-mesh-sub-ns="movies"]');
    expect(select).not.toBeNull();
    setValue(select as HTMLSelectElement, 'apply');
    await flush();

    const puts = callsTo(fetchMock, 'PUT', 'mesh/subscriptions/movies');
    expect(puts).toHaveLength(1);
    expect(JSON.parse(String(puts[0][1]?.body))).toEqual({ mode: 'apply' });
  });

  it('sync now POSTs mesh/sync; propose POSTs to the selected namespace', async () => {
    const fetchMock = router(
      enabledHandlers({
        'POST mesh/sync': () => jsonRes({ ok: true, peers_considered: 1, namespaces_considered: 1, results: [] }),
        'POST mesh/namespaces/movies/propose': () => jsonRes(revision, 201),
      }),
    );
    globalThis.fetch = fetchMock;
    await mount();

    click(buttonWithText('sync now'));
    await flush();
    expect(callsTo(fetchMock, 'POST', 'mesh/sync')).toHaveLength(1);

    click(buttonWithText('propose'));
    await flush();
    expect(callsTo(fetchMock, 'POST', 'mesh/namespaces/movies/propose')).toHaveLength(1);
  });

  it('load revisions renders them and accept resolves with {revision_id, action}', async () => {
    const fetchMock = router(
      enabledHandlers({
        'POST mesh/namespaces/movies/resolve': () =>
          jsonRes({ namespace: 'movies', revision_id: 'rev-001', action: 'accept', applied: true, revision }),
      }),
    );
    globalThis.fetch = fetchMock;
    const el = await mount();

    // ANTES: no revision loaded for the selected namespace yet.
    expect(el.textContent).not.toContain('by peer-1');

    click(buttonWithText('load revisions'));
    await flush();
    expect(el.textContent).toContain('rev-001');
    expect(el.textContent).toContain('by peer-1');

    const acceptBtn = Array.from(document.querySelectorAll('button')).find(
      (b) => b.getAttribute('aria-label')?.includes('rev-001') && b.textContent?.trim() === 'accept',
    );
    click(acceptBtn ?? null);
    await flush();

    const posts = callsTo(fetchMock, 'POST', 'mesh/namespaces/movies/resolve');
    expect(posts).toHaveLength(1);
    expect(JSON.parse(String(posts[0][1]?.body))).toEqual({ revision_id: 'rev-001', action: 'accept' });
  });

  it('registry quick-add POSTs {name, base_url, namespace?} to mesh/registry/local', async () => {
    const fetchMock = router(
      enabledHandlers({
        'POST mesh/registry/local': () => jsonRes({ ...registryEntry, name: 'delta-hub' }, 201),
      }),
    );
    globalThis.fetch = fetchMock;
    await mount();

    setValue(byId('mesh-reg-name') as HTMLInputElement, 'delta-hub');
    setValue(byId('mesh-reg-url') as HTMLInputElement, 'https://delta.example');
    setValue(byId('mesh-reg-ns') as HTMLInputElement, 'lab');
    submitForm(document.getElementById('mesh-registry-add') as HTMLFormElement);
    await flush();

    const posts = callsTo(fetchMock, 'POST', 'mesh/registry/local');
    expect(posts).toHaveLength(1);
    expect(JSON.parse(String(posts[0][1]?.body))).toEqual({
      name: 'delta-hub',
      base_url: 'https://delta.example',
      namespace: 'lab',
    });
  });

  it('saves the mesh token to localStorage hub.meshToken on change', async () => {
    globalThis.fetch = router(enabledHandlers());
    await mount();

    setValue(byId('mesh-token') as HTMLInputElement, 'tok-abc');
    expect(localStorage.getItem('hub.meshToken')).toBe('tok-abc');
  });

  it('labels every input and gives every button visible text (accessibility)', async () => {
    globalThis.fetch = router(enabledHandlers());
    await mount();

    for (const id of ['mesh-peer-name', 'mesh-peer-url', 'mesh-peer-ns', 'mesh-peer-key', 'mesh-token', 'mesh-reg-name', 'mesh-reg-url', 'mesh-reg-ns']) {
      const input = byId(id);
      expect(input, `#${id} exists`).not.toBeNull();
      const label = document.querySelector(`label[for="${id}"]`);
      expect(label, `label for #${id}`).not.toBeNull();
      expect(label?.textContent?.trim().length).toBeGreaterThan(0);
    }
    for (const btn of Array.from(document.querySelectorAll('button'))) {
      expect(btn.textContent?.trim().length).toBeGreaterThan(0);
    }
    expect(document.querySelector('[aria-live]')).not.toBeNull();
  });

  it('polls again after 10s while mounted', async () => {
    vi.useFakeTimers();
    const fetchMock = router(enabledHandlers());
    globalThis.fetch = fetchMock;

    container = document.createElement('div');
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    await act(async () => {
      root.render(<MeshView />);
    });
    await act(async () => {
      await Promise.resolve();
    });
    await act(async () => {
      await Promise.resolve();
    });

    const before = callsTo(fetchMock, 'GET', 'mesh/identity').length;
    expect(before).toBeGreaterThanOrEqual(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });

    expect(callsTo(fetchMock, 'GET', 'mesh/identity').length).toBeGreaterThan(before);
  });
});

describe('MeshView group section', () => {
  it('shows the read-only Group section after load (absent while loading)', async () => {
    let resolveIdentity!: (res: MockResponse) => void;
    const pending = new Promise<MockResponse>((resolve) => {
      resolveIdentity = resolve;
    });
    globalThis.fetch = router(
      enabledHandlers({
        'mesh/identity': () => pending,
        'mesh/group': () => jsonRes(groupDiscovery),
      }),
    );

    container = document.createElement('div');
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    await act(async () => {
      root.render(<MeshView />);
    });

    // DURANTE: identity (and therefore the group fetch) is still in flight.
    expect(container.textContent).toContain('Loading mesh identity…');
    expect(container.textContent).not.toContain('host-1');

    await act(async () => {
      resolveIdentity(jsonRes(identity));
    });
    await flush();

    // DEPOIS: group id, leader, epoch, member states and responsibility counts.
    expect(container.textContent).toContain('Group');
    expect(container.textContent).toContain('host-1');
    expect(container.textContent).toContain('epoch 2');
    expect(container.textContent).toContain('https://alpha.example');
    expect(container.textContent).toContain('idle');
    expect(container.textContent).toContain('1 topic(s)');
    expect(container.textContent).toContain('1 activity(ies)');
    expect(container.textContent).toContain('1 pipeline(s)');
    // Read-only in Task 1: no wake/sleep actions anywhere.
    expect(buttonWithText('wake')).toBeNull();
    expect(buttonWithText('sleep')).toBeNull();
  });

  it('hides the Group section when /mesh/group is 404 (group off), mesh panel stays up', async () => {
    globalThis.fetch = router(enabledHandlers());

    const el = await mount();

    expect(el.textContent).toContain('alpha-hub');
    expect(el.textContent).not.toContain('host-1');
    expect(el.textContent).not.toContain('epoch 2');
  });

  it('renders a degraded discovery (no leader, no members) without crashing', async () => {
    const degraded: MeshGroupDiscovery = {
      group_id: 'host-1',
      leader: null,
      epoch: 0,
      self_node_id: 'node-1',
      state: 'electing',
      members: [],
      pending: [],
    };
    globalThis.fetch = router(enabledHandlers({ 'mesh/group': () => jsonRes(degraded) }));

    const el = await mount();

    expect(el.textContent).toContain('host-1');
    expect(el.textContent).toContain('No group members reported.');
    expect(el.textContent).not.toContain('epoch 2');
  });
});

import { Badge } from '@ravileal/ui/components/Badge';
import Button from '@ravileal/ui/components/Button';
import { Section } from '@ravileal/ui/components/Card';
import StatusDot from '@ravileal/ui/components/StatusDot';
import type { Tone } from '@ravileal/ui';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { FormEvent } from 'react';

import type {
  MeshGroupDiscovery,
  MeshGroupMember,
  MeshIdentity,
  MeshPeer,
  MeshRegistryEntry,
  MeshRollout,
  MeshResolveAction,
  MeshRevision,
  MeshStatus,
  MeshSubscription,
  MeshSubscriptionMode,
} from '../api';
import {
  addMeshPeer,
  addMeshRegistryEntry,
  errorMessage,
  fetchMeshGroup,
  fetchMeshIdentity,
  fetchMeshPeers,
  fetchMeshRegistry,
  fetchMeshRevisions,
  fetchMeshRollout,
  fetchMeshStatus,
  fetchMeshSubscriptions,
  MeshApiError,
  meshToken,
  MESH_TOKEN_KEY,
  patchMeshPeer,
  proposeMeshRevision,
  putMeshRelease,
  resolveMeshConflict,
  setMeshSubscription,
  promoteMeshGroupNode,
  sleepMeshGroupNode,
  triggerMeshSync,
  wakeMeshGroupNode,
} from '../api';
import { rel } from '../format';

/**
 * Mesh panel, ported from the vanilla `#view-mesh` / `loadMesh` / `meshApi`
 * (`8cb6c4d:static/dashboard.html`). Self-contained: it fetches its identity,
 * status, peers, subscriptions and registry on mount, re-polls every 10 s
 * while mounted, and turns an identity 404 into a graceful disabled panel.
 */

type MeshMessage = { kind: 'ok' | 'bad' | 'muted'; text: string } | null;

const POLL_MS = 10_000;
const GUARD_MS = 1500;

function isNotFound(error: unknown): boolean {
  return error instanceof MeshApiError && error.status === 404;
}

function shortKey(value: string): string {
  const text = String(value ?? '');
  return text.length <= 18 ? text : `${text.slice(0, 10)}…${text.slice(-6)}`;
}

function trustTone(trust: string): Tone {
  const t = String(trust || '').toLowerCase();
  if (t === 'trusted') return 'success';
  if (t === 'blocked') return 'danger';
  if (t === 'pending') return 'warning';
  return 'neutral';
}

function groupTone(state: string): Tone {
  const s = String(state || '').toLowerCase();
  if (s === 'leader' || s === 'active_temp') return 'success';
  if (s === 'electing' || s === 'waking') return 'warning';
  return 'neutral';
}

function groupCounts(member: MeshGroupMember): string {
  const r = member.responsibilities;
  const topics = r?.topics?.length ?? 0;
  const activities = r?.activities?.length ?? 0;
  const pipelines = r?.pipelines?.length ?? 0;
  return `${topics} topic(s) · ${activities} activity(ies) · ${pipelines} pipeline(s)`;
}

function revisionTone(status: string): Tone {
  const s = String(status || '').toLowerCase();
  if (/conflict|fail|reject/.test(s)) return 'danger';
  if (/pending|propos/.test(s)) return 'warning';
  return 'success';
}

function Subhead({ children }: { children: string }) {
  return <div className="mesh-subhead">{children}</div>;
}

export default function MeshView() {
  const [loading, setLoading] = useState(true);
  const [disabled, setDisabled] = useState(false);
  const [identity, setIdentity] = useState<MeshIdentity | null>(null);
  const [status, setStatus] = useState<MeshStatus | null>(null);
  const [peers, setPeers] = useState<MeshPeer[]>([]);
  const [subscriptions, setSubscriptions] = useState<MeshSubscription[]>([]);
  const [registry, setRegistry] = useState<MeshRegistryEntry[]>([]);
  // `null` = group section hidden (group mode off / endpoint 404).
  const [group, setGroup] = useState<MeshGroupDiscovery | null>(null);
  const [rollout, setRollout] = useState<MeshRollout | null>(null);
  const [releaseForm, setReleaseForm] = useState({ version: '', image: '', notes: '' });
  const [releaseBusy, setReleaseBusy] = useState(false);
  const [revisions, setRevisions] = useState<MeshRevision[]>([]);
  const [revisionsFor, setRevisionsFor] = useState('');
  const [selectedNs, setSelectedNs] = useState('');
  const [message, setMessage] = useState<MeshMessage>(null);
  const [token, setToken] = useState<string>(() => meshToken());

  const [peerForm, setPeerForm] = useState({ name: '', base_url: '', namespace: '', public_key: '' });
  const [registryForm, setRegistryForm] = useState({ name: '', url: '', namespace: '' });

  const [peerBusyId, setPeerBusyId] = useState<string | null>(null);
  const [addPeerBusy, setAddPeerBusy] = useState(false);
  const [addRegistryBusy, setAddRegistryBusy] = useState(false);
  const [subBusyNs, setSubBusyNs] = useState<string | null>(null);
  const [resolveBusyKey, setResolveBusyKey] = useState<string | null>(null);
  const [syncBusy, setSyncBusy] = useState(false);
  const [proposeBusy, setProposeBusy] = useState(false);
  const [revisionsBusy, setRevisionsBusy] = useState(false);
  const [groupBusyId, setGroupBusyId] = useState<string | null>(null);

  const inflightRef = useRef(false);
  const lastRef = useRef(0);

  const fail = useCallback((error: unknown, prefix: string): boolean => {
    if (isNotFound(error)) {
      setDisabled(true);
      return true;
    }
    setMessage({ kind: 'bad', text: `${prefix}: ${errorMessage(error)}` });
    return false;
  }, []);

  const load = useCallback(
    async (force = false) => {
      if (inflightRef.current) return;
      if (!force && Date.now() - lastRef.current < GUARD_MS) return;
      inflightRef.current = true;
      lastRef.current = Date.now();
      try {
        let nextIdentity: MeshIdentity;
        try {
          nextIdentity = await fetchMeshIdentity();
        } catch (error) {
          if (isNotFound(error)) {
            setDisabled(true);
            setLoading(false);
            return;
          }
          setMessage({ kind: 'bad', text: `Mesh unavailable: ${errorMessage(error)}` });
          setLoading(false);
          return;
        }
        setDisabled(false);
        setIdentity(nextIdentity);
        setLoading(false);

        const [statusRes, peersRes, subsRes, registryRes, groupRes, rolloutRes] = await Promise.allSettled([
          fetchMeshStatus(),
          fetchMeshPeers(),
          fetchMeshSubscriptions(),
          fetchMeshRegistry(),
          fetchMeshGroup(),
          fetchMeshRollout(),
        ]);

        let nextStatus: MeshStatus | null = null;
        if (statusRes.status === 'fulfilled') {
          nextStatus = statusRes.value;
          setStatus(statusRes.value);
        }
        if (peersRes.status === 'fulfilled') setPeers(peersRes.value);
        else if (nextStatus) setPeers(nextStatus.peers);
        if (subsRes.status === 'fulfilled') setSubscriptions(subsRes.value);
        else if (nextStatus) setSubscriptions(nextStatus.subscriptions);
        if (registryRes.status === 'fulfilled') setRegistry(registryRes.value);
        // A group 404 (mode off) only hides the Group section; it must never
        // flip the whole mesh panel into the disabled state.
        if (groupRes.status === 'fulfilled') setGroup(groupRes.value);
        else setGroup(null);
        if (rolloutRes.status === 'fulfilled') setRollout(rolloutRes.value);
      } finally {
        inflightRef.current = false;
      }
    },
    [],
  );

  useEffect(() => {
    void load();
    const timer = window.setInterval(() => {
      if (!document.hidden) void load();
    }, POLL_MS);
    return () => window.clearInterval(timer);
  }, [load]);

  const namespaceNames = useMemo(() => {
    const names = new Set<string>();
    const add = (ns: string | null | undefined) => {
      if (ns) names.add(ns);
    };
    for (const sub of subscriptions) add(sub.namespace);
    for (const head of status?.heads ?? []) add(head.namespace);
    for (const conflict of status?.conflicts ?? []) add(conflict.namespace);
    for (const peer of peers) add(peer.namespace);
    for (const rev of revisions) add(rev.namespace);
    add(identity?.namespace);
    if (selectedNs) names.add(selectedNs);
    return [...names].filter(Boolean);
  }, [identity, peers, revisions, selectedNs, status, subscriptions]);

  useEffect(() => {
    if (namespaceNames.length && !namespaceNames.includes(selectedNs)) {
      setSelectedNs(namespaceNames[0]);
    }
  }, [namespaceNames, selectedNs]);

  const heads = status?.heads ?? [];
  const conflicts = status?.conflicts ?? [];
  const syncStates = status?.sync_states ?? [];

  async function refreshAfter(text: string): Promise<void> {
    setMessage({ kind: 'ok', text });
    await load(true);
  }

  async function loadRevisions(ns: string): Promise<void> {
    if (!ns) {
      setMessage({ kind: 'bad', text: 'Select a namespace to load revisions.' });
      return;
    }
    if (revisionsBusy) return;
    setSelectedNs(ns);
    setRevisionsBusy(true);
    setMessage({ kind: 'muted', text: `Loading revisions for ${ns}…` });
    try {
      const next = await fetchMeshRevisions(ns);
      setRevisions(next);
      setRevisionsFor(ns);
      setMessage({ kind: 'ok', text: `Loaded ${next.length} revision(s) for ${ns}.` });
    } catch (error) {
      if (!fail(error, 'Load revisions failed')) setRevisions([]);
    } finally {
      setRevisionsBusy(false);
    }
  }

  async function onAddPeer(event: FormEvent): Promise<void> {
    event.preventDefault();
    if (disabled || addPeerBusy) return;
    setAddPeerBusy(true);
    setMessage({ kind: 'muted', text: 'Adding peer…' });
    try {
      await addMeshPeer({
        name: peerForm.name.trim(),
        base_url: peerForm.base_url.trim(),
        ...(peerForm.namespace.trim() ? { namespace: peerForm.namespace.trim() } : {}),
        ...(peerForm.public_key.trim() ? { public_key: peerForm.public_key.trim() } : {}),
      });
      setPeerForm({ name: '', base_url: '', namespace: '', public_key: '' });
      await refreshAfter('Peer added.');
    } catch (error) {
      fail(error, 'Add peer failed');
    } finally {
      setAddPeerBusy(false);
    }
  }

  async function onPeerAction(peer: MeshPeer, action: 'trust' | 'block'): Promise<void> {
    if (disabled || peerBusyId === peer.node_id) return;
    setPeerBusyId(peer.node_id);
    setMessage({ kind: 'muted', text: `${action === 'block' ? 'Blocking' : 'Trusting'} peer…` });
    try {
      await patchMeshPeer(peer.node_id, { trust: action === 'block' ? 'blocked' : 'trusted' });
      await refreshAfter('Peer updated.');
    } catch (error) {
      fail(error, 'Peer update failed');
    } finally {
      setPeerBusyId(null);
    }
  }

  async function onSubscriptionMode(ns: string, mode: MeshSubscriptionMode): Promise<void> {
    if (disabled || subBusyNs === ns) return;
    setSubBusyNs(ns);
    setMessage({ kind: 'muted', text: 'Updating subscription…' });
    try {
      await setMeshSubscription(ns, mode);
      await refreshAfter(`Subscription set to ${mode}.`);
    } catch (error) {
      fail(error, 'Subscription update failed');
    } finally {
      setSubBusyNs(null);
    }
  }

  async function onPublishRelease(event: FormEvent<HTMLFormElement>): Promise<void> {
    event.preventDefault();
    if (releaseBusy) return;
    if (!releaseForm.version.trim()) {
      setMessage({ kind: 'bad', text: 'version is required' });
      return;
    }
    setReleaseBusy(true);
    try {
      await putMeshRelease({
        version: releaseForm.version.trim(),
        image: releaseForm.image.trim() || undefined,
        notes: releaseForm.notes.trim() || undefined,
      });
      setMessage({ kind: 'ok', text: `Desired release ${releaseForm.version.trim()} published to mesh.` });
      const r = await fetchMeshRollout().catch(() => null);
      if (r) setRollout(r);
    } catch (error) {
      setMessage({ kind: 'bad', text: `Publish release failed: ${errorMessage(error)}` });
    } finally {
      setReleaseBusy(false);
    }
  }

  async function onSyncNow(): Promise<void> {
    if (disabled || syncBusy) return;
    setSyncBusy(true);
    setMessage({ kind: 'muted', text: 'Syncing…' });
    try {
      await triggerMeshSync();
      await refreshAfter('Sync requested.');
    } catch (error) {
      fail(error, 'Sync failed');
    } finally {
      setSyncBusy(false);
    }
  }

  async function onPropose(): Promise<void> {
    if (disabled || proposeBusy) return;
    if (!selectedNs) {
      setMessage({ kind: 'bad', text: 'Select a namespace to propose.' });
      return;
    }
    setProposeBusy(true);
    setMessage({ kind: 'muted', text: `Proposing revision for ${selectedNs}…` });
    try {
      await proposeMeshRevision(selectedNs);
      await refreshAfter(`Proposal submitted for ${selectedNs}.`);
    } catch (error) {
      fail(error, 'Propose failed');
    } finally {
      setProposeBusy(false);
    }
  }

  async function onResolve(ns: string, revisionId: string, action: MeshResolveAction): Promise<void> {
    const busyKey = `${ns}:${revisionId}`;
    if (disabled || resolveBusyKey === busyKey) return;
    setResolveBusyKey(busyKey);
    setMessage({ kind: 'muted', text: `Resolving ${revisionId} (${action})…` });
    try {
      await resolveMeshConflict(ns, revisionId, action);
      setMessage({ kind: 'ok', text: `Conflict/revision ${action}ed.` });
      await load(true);
      if (selectedNs) await loadRevisions(selectedNs);
    } catch (error) {
      fail(error, 'Resolve failed');
    } finally {
      setResolveBusyKey(null);
    }
  }

  async function onAddRegistry(event: FormEvent): Promise<void> {
    event.preventDefault();
    if (disabled || addRegistryBusy) return;
    setAddRegistryBusy(true);
    setMessage({ kind: 'muted', text: 'Adding registry entry…' });
    try {
      await addMeshRegistryEntry({
        name: registryForm.name.trim(),
        base_url: registryForm.url.trim(),
        ...(registryForm.namespace.trim() ? { namespace: registryForm.namespace.trim() } : {}),
      });
      setRegistryForm({ name: '', url: '', namespace: '' });
      await refreshAfter('Registry entry added.');
    } catch (error) {
      fail(error, 'Registry add failed');
    } finally {
      setAddRegistryBusy(false);
    }
  }

  function onTokenChange(value: string): void {
    setToken(value);
    try {
      localStorage.setItem(MESH_TOKEN_KEY, value.trim());
    } catch {
      // Private mode / disabled storage: the input still works for this page.
    }
  }

  const onWakeMember = useCallback(async (nodeId: string) => {
    setGroupBusyId(nodeId);
    try {
      await wakeMeshGroupNode(nodeId);
      setMessage({ kind: 'ok', text: `Wake sent to ${nodeId.slice(0, 8)}.` });
      const g = await fetchMeshGroup().catch(() => null);
      if (g) setGroup(g);
    } catch (error) {
      fail(error, 'Wake failed');
    } finally {
      setGroupBusyId(null);
    }
  }, [fail]);

  const onSleepMember = useCallback(async (nodeId: string) => {
    setGroupBusyId(nodeId);
    try {
      await sleepMeshGroupNode(nodeId);
      setMessage({ kind: 'ok', text: `Sleep sent to ${nodeId.slice(0, 8)}.` });
      const g = await fetchMeshGroup().catch(() => null);
      if (g) setGroup(g);
    } catch (error) {
      fail(error, 'Sleep failed');
    } finally {
      setGroupBusyId(null);
    }
  }, [fail]);

  const onPromoteMember = useCallback(async (nodeId: string) => {
    setGroupBusyId(nodeId);
    try {
      await promoteMeshGroupNode(nodeId);
      setMessage({ kind: 'ok', text: `Leadership transfer requested to ${nodeId.slice(0, 8)}.` });
      const g = await fetchMeshGroup().catch(() => null);
      if (g) setGroup(g);
    } catch (error) {
      fail(error, 'Promote failed');
    } finally {
      setGroupBusyId(null);
    }
  }, [fail]);

  const identityRows: Array<{ label: string; value: string; mono?: boolean; title?: string }> = identity
    ? [
        { label: 'name', value: identity.name || '—' },
        { label: 'node id', value: identity.node_id || '—' },
        { label: 'namespace', value: identity.namespace || '—' },
        { label: 'app version', value: identity.app_version || '—' },
        { label: 'schema version', value: String(identity.schema_version ?? '—') },
        {
          label: 'public key',
          value: identity.public_key ? shortKey(identity.public_key) : '—',
          mono: true,
          title: identity.public_key || undefined,
        },
      ]
    : [];

  return (
    <div className="mesh-wrap">
      <div className="mesh-status" role={message?.kind === 'bad' ? 'alert' : 'status'} aria-live="polite">
        {message?.text ?? ''}
      </div>

      <Section
        title="Node identity"
        subtitle="This node in the mesh network"
        contentClassName="hub-flush"
        actions={
          <Button type="button" variant="secondary" size="sm" onClick={() => void load(true)}>
            refresh
          </Button>
        }
      >
        {loading ? (
          <div className="mesh-empty">Loading mesh identity…</div>
        ) : disabled ? (
          <div className="mesh-empty">Mesh not enabled on this hub.</div>
        ) : identityRows.length ? (
          <div className="mesh-meta">
            {identityRows.map((row) => (
              <div key={row.label}>
                <div className="mesh-meta-label">{row.label}</div>
                <div className="mesh-meta-value">
                  {row.mono ? (
                    <span className="mesh-meta-value--mono" title={row.title}>
                      {row.value}
                    </span>
                  ) : (
                    row.value
                  )}
                </div>
              </div>
            ))}
          </div>
        ) : (
          <div className="mesh-empty">Identity unavailable.</div>
        )}
      </Section>

      {!disabled && rollout ? (
        <Section title="Rollout" subtitle="Desired release (mesh control plane)" contentClassName="hub-flush">
          <div className="mesh-meta">
            <div>
              <div className="mesh-meta-label">desired version</div>
              <div className="mesh-meta-value">{rollout.desired.version || '—'}</div>
            </div>
            <div>
              <div className="mesh-meta-label">drift</div>
              <div className="mesh-meta-value">
                <Badge tone={rollout.summary.drifted > 0 ? 'warning' : rollout.desired.version ? 'success' : 'neutral'} dot>
                  {rollout.summary.drifted}/{rollout.summary.total} drifted
                </Badge>
              </div>
            </div>
            <div>
              <div className="mesh-meta-label">published</div>
              <div className="mesh-meta-value">{rel(rollout.desired.published_at) || '—'}</div>
            </div>
          </div>
          {rollout.note ? <div className="mesh-note" style={{ margin: '0 12px 10px' }}>{rollout.note}</div> : null}
          <div className="table-wrap mesh-table-wrap">
            <table className="data-table">
              <thead><tr><th>order</th><th>node</th><th>role/state</th><th>version</th><th>drift</th></tr></thead>
              <tbody>
                {rollout.nodes.length === 0 ? (
                  <tr><td colSpan={5} className="mesh-empty">No nodes.</td></tr>
                ) : (
                  rollout.nodes.map((n) => (
                    <tr key={n.node_id}>
                      <td>{n.suggested_step}</td>
                      <td title={n.node_id}><strong>{n.name || shortKey(n.node_id)}</strong><div className="mesh-muted">{n.namespace}</div></td>
                      <td><Badge tone={groupTone(n.role === 'leader' ? 'leader' : n.state)}>{n.role}</Badge> <span className="mesh-muted">{n.state}</span></td>
                      <td><code>{n.app_version || '—'}</code></td>
                      <td><Badge tone={n.drift === 'ok' ? 'success' : n.drift === 'drift' ? 'warning' : 'neutral'} dot>{n.drift}</Badge></td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
          <form className="mesh-form" onSubmit={onPublishRelease}>
            <label className="mesh-field">
              <span className="mesh-label">desired version</span>
              <input className="input" value={releaseForm.version} onChange={(e) => setReleaseForm((p) => ({ ...p, version: e.target.value }))} placeholder="e.g. 1.1.0" required />
            </label>
            <label className="mesh-field">
              <span className="mesh-label">image (optional)</span>
              <input className="input" value={releaseForm.image} onChange={(e) => setReleaseForm((p) => ({ ...p, image: e.target.value }))} placeholder="ghcr.io/ravileal/nervature:..." />
            </label>
            <label className="mesh-field">
              <span className="mesh-label">notes (optional)</span>
              <input className="input" value={releaseForm.notes} onChange={(e) => setReleaseForm((p) => ({ ...p, notes: e.target.value }))} placeholder="what changes" />
            </label>
            <div className="mesh-form-actions">
              <Button type="submit" variant="primary" size="sm" disabled={releaseBusy}>{releaseBusy ? 'Publishing…' : 'Publish desired version'}</Button>
            </div>
          </form>
        </Section>
      ) : null}

      {group && !disabled ? (
        <Section title="Group" subtitle="Host group" contentClassName="hub-flush">
          <div className="mesh-meta">
            <div>
              <div className="mesh-meta-label">group id</div>
              <div className="mesh-meta-value">{group.group_id || '—'}</div>
            </div>
            <div>
              <div className="mesh-meta-label">leader</div>
              <div className="mesh-meta-value" title={group.leader?.public_url || undefined}>
                {group.leader?.name || '—'}
              </div>
            </div>
            <div>
              <div className="mesh-meta-label">epoch</div>
              <div className="mesh-meta-value">{`epoch ${group.epoch}`}</div>
            </div>
            <div>
              <div className="mesh-meta-label">this node</div>
              <div className="mesh-meta-value">{group.state || '—'}</div>
            </div>
          </div>
          {group.members.length ? (
            group.members.map((member) => {
              const meta = [
                member.public_url,
                member.namespace ? `ns ${member.namespace}` : '',
                `priority ${member.priority}`,
                groupCounts(member),
                member.last_seen_at ? `last seen ${rel(member.last_seen_at)}` : '',
              ]
                .filter(Boolean)
                .join(' · ');
              return (
                <div className="mesh-row" key={member.node_id}>
                  <StatusDot className="mesh-row-dot" tone={groupTone(member.state)} title={member.state} />
                  <div className="mesh-row-who">
                    <div className="mesh-row-name">
                      <span>{member.name || member.node_id || 'member'}</span>
                      <Badge variant="outline" tone={groupTone(member.state)}>
                        {member.state || 'unknown'}
                      </Badge>
                      <Badge variant="outline" tone="neutral">
                        {member.role || 'member'}
                      </Badge>
                    </div>
                    {meta ? (
                      <div className="mesh-row-meta" title={meta}>
                        {meta}
                      </div>
                    ) : null}
                    <div className="mesh-subbar" style={{ marginTop: 8, display: 'flex', gap: 8 }}>
                      <Button
                        variant="secondary"
                        size="sm"
                        disabled={groupBusyId === member.node_id}
                        onClick={() => void onWakeMember(member.node_id)}
                      >
                        {groupBusyId === member.node_id ? '…' : 'Wake'}
                      </Button>
                      <Button
                        variant="secondary"
                        size="sm"
                        disabled={groupBusyId === member.node_id}
                        onClick={() => void onSleepMember(member.node_id)}
                      >
                        {groupBusyId === member.node_id ? '…' : 'Sleep'}
                      </Button>
                      <Button
                        variant="secondary"
                        size="sm"
                        disabled={groupBusyId === member.node_id || member.node_id === group.leader?.node_id}
                        onClick={() => void onPromoteMember(member.node_id)}
                        title="Transfer leadership to this node (blue/green cutover)"
                      >
                        {groupBusyId === member.node_id ? '…' : 'Promote'}
                      </Button>
                    </div>
                  </div>
                </div>
              );
            })
          ) : (
            <div className="mesh-empty">No group members reported.</div>
          )}
          <div className="mesh-meta" style={{ marginTop: 12 }}>
            <div>
              <div className="mesh-meta-label">pending configs</div>
              <div className="mesh-meta-value">{(group.pending_configs ?? group.pending ?? []).length || 0}</div>
            </div>
          </div>
          {(group.pending_configs ?? group.pending ?? []).length ? (
            (group.pending_configs ?? group.pending ?? []).map((p) => (
              <div className="mesh-row" key={`${p.namespace}:${p.revision_id}`}>
                <StatusDot className="mesh-row-dot" tone="warning" title="pending_owner_ack" />
                <div className="mesh-row-who">
                  <div className="mesh-row-name">
                    <span>{p.namespace}</span>
                    <Badge variant="outline" tone="warning">pending_owner_ack</Badge>
                  </div>
                  <div className="mesh-row-meta" title={p.revision_id}>
                    {`rev ${p.revision_id.slice(0, 12)} · owner ${p.owner_node_id ?? '—'}${p.since ? ` · since ${rel(p.since)}` : ''}`}
                  </div>
                </div>
              </div>
            ))
          ) : (
            <div className="mesh-empty">No pending owner-ack configs.</div>
          )}
        </Section>
      ) : null}

      <div className="mesh-split">
        <Section title="Peers" subtitle="Known mesh peers and trust" contentClassName="hub-flush">
          <form id="mesh-add-peer" className="mesh-form" onSubmit={(event) => void onAddPeer(event)}>
            <label htmlFor="mesh-peer-name">
              Name
              <input
                id="mesh-peer-name"
                type="text"
                placeholder="peer-name"
                required
                disabled={disabled}
                value={peerForm.name}
                onChange={(event) => setPeerForm((form) => ({ ...form, name: event.target.value }))}
              />
            </label>
            <label htmlFor="mesh-peer-url">
              Base URL
              <input
                id="mesh-peer-url"
                type="url"
                placeholder="https://peer.example"
                required
                disabled={disabled}
                value={peerForm.base_url}
                onChange={(event) => setPeerForm((form) => ({ ...form, base_url: event.target.value }))}
              />
            </label>
            <label htmlFor="mesh-peer-ns">
              Namespace
              <input
                id="mesh-peer-ns"
                type="text"
                placeholder="optional"
                disabled={disabled}
                value={peerForm.namespace}
                onChange={(event) => setPeerForm((form) => ({ ...form, namespace: event.target.value }))}
              />
            </label>
            <label htmlFor="mesh-peer-key">
              Public key
              <input
                id="mesh-peer-key"
                type="text"
                placeholder="optional"
                disabled={disabled}
                value={peerForm.public_key}
                onChange={(event) => setPeerForm((form) => ({ ...form, public_key: event.target.value }))}
              />
            </label>
            <div className="mesh-actions">
              <Button type="submit" variant="primary" size="sm" disabled={disabled || addPeerBusy}>
                add peer
              </Button>
            </div>
          </form>
          {disabled ? (
            <div className="mesh-empty">Mesh not enabled.</div>
          ) : peers.length ? (
            peers.map((peer) => {
              const meta = [
                peer.base_url,
                peer.namespace ? `ns ${peer.namespace}` : '',
                peer.public_key ? `key ${shortKey(peer.public_key)}` : '',
              ]
                .filter(Boolean)
                .join(' · ');
              const subline = [
                peer.last_seen_at ? `last seen ${rel(peer.last_seen_at)}` : '',
                peer.last_error ? `error: ${peer.last_error}` : '',
              ]
                .filter(Boolean)
                .join(' · ');
              const busy = peerBusyId === peer.node_id;
              return (
                <div className="mesh-row" key={peer.node_id}>
                  <StatusDot className="mesh-row-dot" tone={trustTone(peer.trust)} title={peer.trust} />
                  <div className="mesh-row-who">
                    <div className="mesh-row-name">
                      <span>{peer.name || peer.node_id || 'peer'}</span>
                      <Badge variant="outline" tone={trustTone(peer.trust)}>
                        {peer.trust || 'unknown'}
                      </Badge>
                    </div>
                    {meta ? (
                      <div className="mesh-row-meta" title={meta}>
                        {meta}
                      </div>
                    ) : null}
                    {subline ? (
                      <div className="mesh-row-sub" title={subline}>
                        {subline}
                      </div>
                    ) : null}
                  </div>
                  <div className="mesh-actions">
                    <Button
                      type="button"
                      variant="secondary"
                      size="sm"
                      aria-label={`trust ${peer.name || peer.node_id}`}
                      disabled={disabled || busy}
                      onClick={() => void onPeerAction(peer, 'trust')}
                    >
                      trust
                    </Button>
                    <Button
                      type="button"
                      variant="danger"
                      size="sm"
                      aria-label={`block ${peer.name || peer.node_id}`}
                      disabled={disabled || busy}
                      onClick={() => void onPeerAction(peer, 'block')}
                    >
                      block
                    </Button>
                  </div>
                </div>
              );
            })
          ) : (
            <div className="mesh-empty">{loading ? 'No peers loaded.' : 'No peers known.'}</div>
          )}
        </Section>

        <Section title="Subscriptions" subtitle="Observe or apply remote namespaces" contentClassName="hub-flush">
          {disabled ? (
            <div className="mesh-empty">Mesh not enabled.</div>
          ) : subscriptions.length ? (
            subscriptions.map((sub) => (
              <div className="mesh-row" key={sub.namespace}>
                <StatusDot
                  className="mesh-row-dot"
                  tone={sub.mode === 'apply' ? 'success' : 'warning'}
                  title={sub.mode}
                />
                <div className="mesh-row-who">
                  <div className="mesh-row-name">
                    <span>{sub.namespace || '(namespace)'}</span>
                    <Badge variant="outline" tone={sub.mode === 'apply' ? 'success' : 'warning'}>
                      {sub.mode || 'observe'}
                    </Badge>
                  </div>
                  <div className="mesh-row-sub">{`updated ${rel(sub.updated_at)}`}</div>
                </div>
                <div className="mesh-actions">
                  <label htmlFor={`mesh-sub-${sub.namespace}`} className="mesh-sr-only">
                    {`Mode for ${sub.namespace}`}
                  </label>
                  <select
                    id={`mesh-sub-${sub.namespace}`}
                    className="mesh-inline-select"
                    data-mesh-sub-ns={sub.namespace}
                    aria-label={`Mode for ${sub.namespace}`}
                    value={sub.mode === 'apply' ? 'apply' : 'observe'}
                    disabled={disabled || subBusyNs === sub.namespace}
                    onChange={(event) =>
                      void onSubscriptionMode(sub.namespace, event.target.value as MeshSubscriptionMode)
                    }
                  >
                    <option value="observe">observe</option>
                    <option value="apply">apply</option>
                  </select>
                </div>
              </div>
            ))
          ) : (
            <div className="mesh-empty">{loading ? 'No subscriptions loaded.' : 'No subscriptions.'}</div>
          )}
        </Section>
      </div>

      <Section
        title="Revisions & conflicts"
        subtitle="Heads, sync state, and conflict resolution"
        contentClassName="hub-flush"
        actions={
          <Button type="button" variant="secondary" size="sm" disabled={disabled || syncBusy} onClick={() => void onSyncNow()}>
            sync now
          </Button>
        }
      >
        <div className="mesh-toolbar">
          <label htmlFor="mesh-ns-select">
            Namespace
            <select
              id="mesh-ns-select"
              className="mesh-inline-select"
              disabled={disabled}
              value={disabled ? '' : selectedNs}
              onChange={(event) => {
                setSelectedNs(event.target.value);
                setRevisions([]);
                setRevisionsFor('');
              }}
            >
              {disabled ? (
                <option value="">(mesh disabled)</option>
              ) : namespaceNames.length ? (
                namespaceNames.map((ns) => (
                  <option key={ns} value={ns}>
                    {ns}
                  </option>
                ))
              ) : (
                <option value="">(no namespace)</option>
              )}
            </select>
          </label>
          <label htmlFor="mesh-token">
            Mesh token
            <input
              id="mesh-token"
              className="mesh-inline-input"
              type="password"
              autoComplete="off"
              placeholder="optional"
              value={token}
              onChange={(event) => onTokenChange(event.target.value)}
            />
          </label>
          <Button
            type="button"
            variant="secondary"
            size="sm"
            disabled={disabled || proposeBusy || !selectedNs}
            onClick={() => void onPropose()}
          >
            propose
          </Button>
          <Button
            type="button"
            variant="secondary"
            size="sm"
            disabled={disabled || revisionsBusy || !selectedNs}
            onClick={() => void loadRevisions(selectedNs)}
          >
            load revisions
          </Button>
        </div>

        {disabled ? (
          <div className="mesh-empty">Mesh not enabled.</div>
        ) : (
          <>
            {heads.length ? (
              <>
                <Subhead>Heads</Subhead>
                {heads.map((head) => (
                  <div className="mesh-row" key={`${head.namespace}:${head.revision_id}`}>
                    <StatusDot className="mesh-row-dot" tone="success" title="head" />
                    <div className="mesh-row-who">
                      <div className="mesh-row-name">
                        <span>{head.namespace || '(namespace)'}</span>
                        <Badge variant="outline" tone="success">
                          head
                        </Badge>
                      </div>
                      <div className="mesh-row-meta" title={head.revision_id}>
                        {`revision ${head.revision_id || '—'}`}
                      </div>
                    </div>
                  </div>
                ))}
              </>
            ) : (
              <div className="mesh-empty">No heads reported.</div>
            )}

            {conflicts.length ? (
              <>
                <Subhead>Conflicts</Subhead>
                {conflicts.map((conflict) => {
                  const busy = resolveBusyKey === `${conflict.namespace}:${conflict.revision_id}`;
                  return (
                    <div className="mesh-row" key={conflict.revision_id}>
                      <StatusDot className="mesh-row-dot" tone="danger" title="conflict" />
                      <div className="mesh-row-who">
                        <div className="mesh-row-name">
                          <span>{conflict.namespace || '(namespace)'}</span>
                          <Badge variant="outline" tone="danger">
                            conflict
                          </Badge>
                        </div>
                        <div className="mesh-row-meta" title={conflict.revision_id}>
                          {conflict.revision_id
                            ? `revision ${conflict.revision_id} · ${conflict.status || 'conflict'}`
                            : conflict.status || 'conflict'}
                        </div>
                      </div>
                      {conflict.revision_id ? (
                        <div className="mesh-actions">
                          <Button
                            type="button"
                            variant="secondary"
                            size="sm"
                            aria-label={`accept revision ${conflict.revision_id}`}
                            disabled={busy}
                            onClick={() => void onResolve(conflict.namespace, conflict.revision_id, 'accept')}
                          >
                            accept
                          </Button>
                          <Button
                            type="button"
                            variant="danger"
                            size="sm"
                            aria-label={`reject revision ${conflict.revision_id}`}
                            disabled={busy}
                            onClick={() => void onResolve(conflict.namespace, conflict.revision_id, 'reject')}
                          >
                            reject
                          </Button>
                        </div>
                      ) : null}
                    </div>
                  );
                })}
              </>
            ) : (
              <div className="mesh-empty">No conflicts.</div>
            )}

            {!selectedNs ? (
              <div className="mesh-empty">Select a namespace to load revisions.</div>
            ) : revisionsFor !== selectedNs || !revisions.length ? (
              <div className="mesh-empty">{`No revisions loaded for ${selectedNs}.`}</div>
            ) : (
              <>
                <Subhead>{`Revisions (${selectedNs})`}</Subhead>
                {revisions.map((rev) => {
                  const busy = resolveBusyKey === `${selectedNs}:${rev.revision_id}`;
                  const detail = [
                    rev.author_node_id ? `by ${rev.author_node_id}` : '',
                    rev.created_at ? rel(rev.created_at) : '',
                  ]
                    .filter(Boolean)
                    .join(' · ');
                  return (
                    <div className="mesh-row" key={rev.revision_id}>
                      <StatusDot className="mesh-row-dot" tone={revisionTone(rev.status)} title={rev.status} />
                      <div className="mesh-row-who">
                        <div className="mesh-row-name">
                          <span className="mesh-mono">{rev.revision_id || '—'}</span>
                          <Badge variant="outline" tone={revisionTone(rev.status)}>
                            {rev.status || 'unknown'}
                          </Badge>
                        </div>
                        {detail ? <div className="mesh-row-sub">{detail}</div> : null}
                      </div>
                      <div className="mesh-actions">
                        <Button
                          type="button"
                          variant="secondary"
                          size="sm"
                          aria-label={`accept revision ${rev.revision_id}`}
                          disabled={busy}
                          onClick={() => void onResolve(selectedNs, rev.revision_id, 'accept')}
                        >
                          accept
                        </Button>
                        <Button
                          type="button"
                          variant="danger"
                          size="sm"
                          aria-label={`reject revision ${rev.revision_id}`}
                          disabled={busy}
                          onClick={() => void onResolve(selectedNs, rev.revision_id, 'reject')}
                        >
                          reject
                        </Button>
                      </div>
                    </div>
                  );
                })}
              </>
            )}

            {syncStates.length ? (
              <>
                <Subhead>Sync states</Subhead>
                {syncStates.map((state) => {
                  const line = [
                    state.peer_node_id ? `peer ${state.peer_node_id}` : '',
                    state.status || 'unknown',
                    state.last_sync_at ? rel(state.last_sync_at) : '',
                    state.detail ?? '',
                  ]
                    .filter(Boolean)
                    .join(' · ');
                  return (
                    <div className="mesh-row" key={`${state.namespace}:${state.peer_node_id}`}>
                      <div className="mesh-row-who">
                        <div className="mesh-row-name">{state.namespace || '(namespace)'}</div>
                        <div className="mesh-row-sub" title={line}>
                          {line}
                        </div>
                      </div>
                    </div>
                  );
                })}
              </>
            ) : null}
          </>
        )}
      </Section>

      <Section
        title="Local registry"
        subtitle="Quick-add local registry entries"
        contentClassName="hub-flush"
        actions={
          <Button type="button" variant="secondary" size="sm" onClick={() => void load(true)}>
            reload
          </Button>
        }
      >
        <form id="mesh-registry-add" className="mesh-form" onSubmit={(event) => void onAddRegistry(event)}>
          <label htmlFor="mesh-reg-name">
            Name
            <input
              id="mesh-reg-name"
              type="text"
              placeholder="service name"
              required
              disabled={disabled}
              value={registryForm.name}
              onChange={(event) => setRegistryForm((form) => ({ ...form, name: event.target.value }))}
            />
          </label>
          <label htmlFor="mesh-reg-url">
            URL
            <input
              id="mesh-reg-url"
              type="url"
              placeholder="https://..."
              required
              disabled={disabled}
              value={registryForm.url}
              onChange={(event) => setRegistryForm((form) => ({ ...form, url: event.target.value }))}
            />
          </label>
          <label htmlFor="mesh-reg-ns">
            Namespace
            <input
              id="mesh-reg-ns"
              type="text"
              placeholder="optional"
              disabled={disabled}
              value={registryForm.namespace}
              onChange={(event) => setRegistryForm((form) => ({ ...form, namespace: event.target.value }))}
            />
          </label>
          <div className="mesh-actions">
            <Button type="submit" variant="primary" size="sm" disabled={disabled || addRegistryBusy}>
              add to registry
            </Button>
          </div>
        </form>
        {disabled ? (
          <div className="mesh-empty">Mesh not enabled.</div>
        ) : registry.length ? (
          registry.map((entry) => {
            const meta = [entry.base_url, entry.namespace ? `ns ${entry.namespace}` : '']
              .filter(Boolean)
              .join(' · ');
            return (
              <div className="mesh-row" key={`${entry.node_id}:${entry.name}`}>
                <div className="mesh-row-who">
                  <div className="mesh-row-name">{entry.name || 'entry'}</div>
                  {meta ? (
                    <div className="mesh-row-meta" title={meta}>
                      {meta}
                    </div>
                  ) : null}
                </div>
              </div>
            );
          })
        ) : (
          <div className="mesh-empty">{loading ? 'No registry entries loaded.' : 'No local registry entries.'}</div>
        )}
      </Section>
    </div>
  );
}

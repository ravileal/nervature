import Alert from '@ravileal/ui/components/Alert';
import AppHeader from '@ravileal/ui/components/AppHeader';
import { Badge } from '@ravileal/ui/components/Badge';
import Button from '@ravileal/ui/components/Button';
import FreshnessStamp from '@ravileal/ui/components/FreshnessStamp';
import { SegmentedControl } from '@ravileal/ui/components/SegmentedControl';
import StatusDot from '@ravileal/ui/components/StatusDot';
import type { ReactNode } from 'react';

import type { HubInfo, Stats } from '../api';
import type { View } from '../views';
import StatTiles from './StatTiles';

const TABS = [
  { value: 'graph', label: 'Graph' },
  { value: 'list', label: 'List' },
  { value: 'seq', label: 'Sequence' },
  { value: 'pipelines', label: 'Pipelines' },
  { value: 'queue', label: 'Fila' },
  { value: 'mesh', label: 'Mesh' },
];

/** `Date.parse` that answers `null` instead of NaN, so the stamp can show "loading…". */
function epoch(iso: string | null | undefined): number | null {
  if (!iso) return null;
  const at = Date.parse(iso);
  return Number.isNaN(at) ? null : at;
}

interface ShellProps {
  hub: HubInfo | null;
  stats: Stats | null;
  error: string | null;
  view: View;
  onView: (view: View) => void;
  children: ReactNode;
}

/**
 * Page chrome: brand + view switcher + freshness stamp in one `AppHeader`, the
 * unreachable-hub banner, the stat tiles and the content column.
 *
 * The header stamp replaces the hand-rolled two-line `#stamp`; it ticks on its
 * own every second, exactly like the vanilla one did on every poll.
 */
export default function Shell({ hub, stats, error, view, onView, children }: ShellProps) {
  const checkedAt = epoch(hub?.checked_at);
  const startedAt = checkedAt != null && hub ? checkedAt - (hub.uptime_s ?? 0) * 1000 : null;

  return (
    <div className="hub-app">
      <AppHeader
        brand={
          <span className="hub-brand">
            <StatusDot
              tone={hub ? (hub.ok ? 'success' : 'danger') : 'neutral'}
              halo
              title={hub ? (hub.ok ? 'hub ok' : 'hub down') : 'hub not read yet'}
            />
            <span className="hub-brand-name">Nervature</span>
            {hub?.version ? (
              <Badge variant="outline" tone="neutral">
                {`v${hub.version}`}
              </Badge>
            ) : null}
          </span>
        }
        nav={
          <SegmentedControl
            items={TABS}
            value={view}
            onChange={(next) => onView(next as View)}
            ariaLabel="dashboard view"
            size="sm"
          />
        }
        meta={<FreshnessStamp updatedAt={checkedAt} startedAt={startedAt} />}
        actions={
          // `fit` belongs to the graph, which lands in the next step; the button
          // stays visible in its place so the toolbar does not move then.
          view === 'graph' ? (
            <Button variant="secondary" size="sm" disabled title="fit the whole graph (arrives with the graph)">
              fit
            </Button>
          ) : null
        }
      />

      <div className="hub-main">
        {error ? (
          <Alert tone="danger" title="hub unreachable">
            {error}
          </Alert>
        ) : null}
        <StatTiles stats={stats} />
        {children}
      </div>
    </div>
  );
}

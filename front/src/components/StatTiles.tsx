import StatCard from '@ravileal/ui/components/StatCard';

import type { Stats } from '../api';
import { rel } from '../format';

interface StatTilesProps {
  stats: Stats | null;
}

/**
 * The four headline numbers. Same four the vanilla page drew by hand, now the
 * kit `StatCard`; `Queued`/`Failed` carry a tone only when non-zero, so a quiet
 * hub reads as four neutral tiles.
 */
export default function StatTiles({ stats }: StatTilesProps) {
  const deliveries = stats?.deliveries ?? {};
  const queued = (deliveries.pending ?? 0) + (deliveries.delivering ?? 0);
  const failed = (deliveries.permanent_failure ?? 0) + (deliveries.failed ?? 0);

  return (
    <div className="hub-tiles">
      <StatCard label="Events" value={stats ? stats.events_total : '—'} />
      <StatCard
        label="Last event"
        value={stats?.last_event_at ? rel(stats.last_event_at) : 'none'}
      />
      <StatCard
        label="Queued"
        value={queued}
        hint={queued ? 'waiting' : undefined}
        tone={queued ? 'warning' : 'neutral'}
      />
      <StatCard
        label="Failed"
        value={failed}
        hint={failed ? 'needs retry' : undefined}
        tone={failed ? 'danger' : 'neutral'}
      />
    </div>
  );
}

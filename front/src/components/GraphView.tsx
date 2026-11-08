import { Card } from '@ravileal/ui/components/Card';
import EmptyState from '@ravileal/ui/components/EmptyState';

import type { Topic } from '../api';

interface GraphViewProps {
  topics: Topic[];
}

/**
 * Placeholder for the pan/zoom graph — the ONE file the next step rewrites.
 *
 * It is deliberately a full component rather than a hidden tab: the switcher
 * keeps its three segments, the payload is passed in, and the next agent only
 * replaces the body of this file (canvas, particles, node detail sheet).
 */
export default function GraphView({ topics }: GraphViewProps) {
  const subscribers = topics.reduce((total, topic) => total + (topic.subscribers?.length ?? 0), 0);

  return (
    <Card padding="none">
      <EmptyState
        title="the graph builds in the next step"
        description={`${topics.length} topics and ${subscribers} connection points are already in /status — pan/zoom, particles and the node sheet land in the next change.`}
      />
    </Card>
  );
}

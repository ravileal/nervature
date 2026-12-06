import { Badge } from '@ravileal/ui/components/Badge';
import { Section } from '@ravileal/ui/components/Card';
import { ListRow } from '@ravileal/ui/components/ListScreen';
import StatusDot from '@ravileal/ui/components/StatusDot';
import ToneText from '@ravileal/ui/components/ToneText';
import type { Tone } from '@ravileal/ui';

import type { Activity } from '../api';
import { lastResult, whenNext, type WhenKey } from '../format';
import { toneOf } from '../palette';

/** "next run" tone: a late slot is the one thing the operator must not miss. */
const WHEN_TONE: Record<WhenKey, Tone> = {
  near: 'neutral',
  soon: 'warning',
  late: 'danger',
  off: 'neutral',
};

function ScheduleRow({ activity }: { activity: Activity }) {
  const result = lastResult(activity);
  const when = whenNext(activity.next_run_at);
  const runs = `${Number(activity.runs_count || 0)}/${activity.max_runs == null ? '∞' : activity.max_runs}`;

  return (
    <ListRow
      className="hub-sched-row"
      style={{ alignItems: 'flex-start', gap: 9, padding: '10px 20px' }}
    >
      <StatusDot className="hub-row-dot" tone={toneOf(result.k)} title={result.label} />
      <div className="hub-who">
        <div className="hub-sched-name">
          <span>{activity.name}</span>
          {activity.status === 'active' ? null : (
            <Badge variant="outline" tone="neutral">
              {activity.status}
            </Badge>
          )}
        </div>
        <ToneText
          as="div"
          className="hub-sched-last"
          size="sm"
          weight="medium"
          tone={toneOf(result.k)}
          title={result.tip}
        >
          {result.label}
        </ToneText>
      </div>
      <div className="hub-sched-right">
        <ToneText as="div" className="hub-sched-when" tone={WHEN_TONE[when.k]} tabular>
          {when.label}
        </ToneText>
        <div className="hub-sched-runs">{`${runs} runs`}</div>
      </div>
    </ListRow>
  );
}

interface SchedulesProps {
  activities: Activity[];
}

/** The Schedules panel under every view: what fires next and how the last slot went. */
export default function Schedules({ activities }: SchedulesProps) {
  return (
    <Section title="Agendamentos" contentClassName="hub-flush">
      {activities.length ? (
        activities.map((activity) => (
          <ScheduleRow key={activity.slug ?? activity.name} activity={activity} />
        ))
      ) : (
        <div className="hub-empty-row">nenhum agendamento</div>
      )}
    </Section>
  );
}

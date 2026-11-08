import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import type { Flow, Status, Trace } from '../api';
import ListView from '../components/ListView';
import Schedules from '../components/Schedules';
import SequenceView from '../components/SequenceView';
import TraceView from '../components/TraceView';
import flowFixture from '../__fixtures__/flow.json';
import statusFixture from '../__fixtures__/status.json';
import traceFixture from '../__fixtures__/trace.json';

// The views are pure functions of the JSON, so they render to a string with no
// DOM at all: no testing-library, no jsdom, no fetch mock.
const status = statusFixture as unknown as Status;
const flow = flowFixture as unknown as Flow;
const trace = traceFixture as unknown as Trace;

const count = (html: string, marker: string) => html.split(marker).length - 1;
const noop = () => undefined;

describe('ListView', () => {
  const html = renderToStaticMarkup(<ListView topics={status.topics} />);

  it('renders one block per topic', () => {
    expect(count(html, 'class="hub-topic"')).toBe(2);
  });

  it('renders one row per subscriber and an empty row for a subscriber-less topic', () => {
    expect(count(html, 'class="hub-who"')).toBe(2);
    expect(count(html, 'no subscribers')).toBe(1);
  });

  it('shows the state word of every connection point', () => {
    expect(html).toContain('online');
    expect(html).toContain('retired');
  });

  it('falls back to an empty state when no topic is declared', () => {
    expect(renderToStaticMarkup(<ListView topics={[]} />)).toContain('no topics declared');
  });
});

describe('SequenceView', () => {
  const html = renderToStaticMarkup(
    <SequenceView
      topics={status.topics.map((topic) => topic.name)}
      per={3}
      topic=""
      flow={flow}
      error={null}
      onPer={noop}
      onTopic={noop}
    />,
  );

  it('renders one card per event', () => {
    expect(count(html, 'hub-event hub-event--')).toBe(3);
  });

  it('renders one line per delivery, and a note when the event has none', () => {
    expect(count(html, 'class="hub-delivery"')).toBe(3);
    expect(count(html, 'no subscriber on this topic')).toBe(1);
  });

  it('indents an event whose cause is inside the window', () => {
    expect(count(html, 'hub-event--nested')).toBe(1);
  });

  it('prints the window stamp', () => {
    expect(html).toContain('3 events · 3/topic');
  });

  it('shows the fetch error instead of the rows', () => {
    const failed = renderToStaticMarkup(
      <SequenceView
        topics={[]}
        per={3}
        topic=""
        flow={flow}
        error="HTTP 500"
        onPer={noop}
        onTopic={noop}
      />,
    );
    expect(failed).toContain('flow unavailable: HTTP 500');
    expect(count(failed, 'hub-event hub-event--')).toBe(0);
  });
});

describe('Schedules', () => {
  const html = renderToStaticMarkup(<Schedules activities={status.activities} />);

  it('renders one row per activity', () => {
    expect(count(html, 'class="hub-sched-row"')).toBe(2);
  });

  it('shows the last result and the next slot', () => {
    expect(html).toContain('publicado');
    expect(html).toContain('pausado');
    expect(html).toContain('sem próximo');
    expect(html).toContain('3/5 runs');
  });

  it('falls back to an empty row', () => {
    expect(renderToStaticMarkup(<Schedules activities={[]} />)).toContain('nenhum agendamento');
  });
});

describe('TraceView', () => {
  const html = renderToStaticMarkup(
    <TraceView anchors={status.anchors} anchorKey="tvdb=371310" trace={trace} error={null} onAnchor={noop} />,
  );

  it('renders one waterfall row per timeline entry', () => {
    // Each row carries the base class plus its tone class, so the opening class
    // attribute is the marker, not the bare class name.
    expect(count(html, 'class="ui-timeline-row')).toBe(3);
  });

  it('prints the coverage line', () => {
    expect(html).toContain('proxy');
    expect(html).toContain('correlacionado');
  });

  it('offers every related key as a chip', () => {
    expect(count(html, 'torrent=0123456789abcdef0123456…')).toBe(1);
  });

  it('prints the avisos as a note', () => {
    expect(html).toContain('um elo sem duração');
  });

  it('keeps an anchor that left the /status window as an option', () => {
    const kept = renderToStaticMarkup(
      <TraceView anchors={[]} anchorKey="tvdb=999" trace={null} error={null} onAnchor={noop} />,
    );
    expect(kept).toContain('tvdb=999 · kept');
  });

  it('explains an empty waterfall and a hub with no anchor', () => {
    const empty = renderToStaticMarkup(
      <TraceView
        anchors={status.anchors}
        anchorKey=""
        trace={{ ...trace, linha_do_tempo: [], relacionadas: [], avisos: [] }}
        error={null}
        onAnchor={noop}
      />,
    );
    expect(empty).toContain('nada na janela desta âncora');
    expect(
      renderToStaticMarkup(
        <TraceView anchors={[]} anchorKey="" trace={null} error={null} onAnchor={noop} />,
      ),
    ).toContain('o proxy ainda não extraiu id nenhum');
  });

  it('shows a failure instead of the waterfall', () => {
    const failed = renderToStaticMarkup(
      <TraceView anchors={[]} anchorKey="tvdb=1" trace={null} error="HTTP 502" onAnchor={noop} />,
    );
    expect(failed).toContain('rastro indisponível: HTTP 502');
    expect(failed).toContain('falhou');
  });
});

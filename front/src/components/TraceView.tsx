import { Chip } from '@ravileal/ui/components/Badge';
import { Section } from '@ravileal/ui/components/Card';
import MetaList from '@ravileal/ui/components/MetaList';
import NoteBlock from '@ravileal/ui/components/NoteBlock';
import Select from '@ravileal/ui/components/Select';
import { Timeline } from '@ravileal/ui/components/Timeline';
import type { TimelineItem } from '@ravileal/ui/components/Timeline';

import { anchorLabel, splitAnchor } from '../api';
import type { Anchor, Trace, TraceRow } from '../api';
import { fmtDur, rel, short } from '../format';
import { traceTone } from '../palette';

/** A row whose text mentions a failure is read as failed, whatever its source says. */
function traceBad(row: TraceRow): boolean {
  return /FALHA|permanent_failure|ERRO|failed|error/i.test(`${row.para ?? ''} ${row.detalhe ?? ''}`);
}

/** `a → b · detail`, the muted sub-line of a hop. */
function detailOf(row: TraceRow): string {
  const hops = row.quem && row.para ? `${row.quem} → ${row.para}` : row.para || row.quem || '';
  return [hops, row.detalhe].filter(Boolean).join(' · ');
}

interface TraceViewProps {
  anchors: Anchor[];
  anchorKey: string;
  trace: Trace | null;
  error: string | null;
  onAnchor: (key: string) => void;
}

/**
 * The Trace panel: pick an anchor (`kind=value`, exactly what `/trace` takes) and
 * read the waterfall of both sources joined by that key.
 *
 * Nothing here guesses a kind from the value: the proxy recorded the kind when
 * it extracted the id, and "1" as a tvdb id is not "1" as a torrent.
 */
export default function TraceView({ anchors, anchorKey, trace, error, onAnchor }: TraceViewProps) {
  const options = anchors.map((anchor) => ({
    value: anchorLabel(anchor),
    label: `${anchor.kind}=${short(anchor.value, 26)} · ${anchor.requests || 0} req`,
  }));
  // The chosen anchor survives the refresh even when it left the two-day window:
  // it enters as an extra option instead of the panel jumping to the newest one.
  if (anchorKey && !anchors.some((anchor) => anchorLabel(anchor) === anchorKey)) {
    const { kind, value } = splitAnchor(anchorKey);
    options.unshift({ value: anchorKey, label: `${kind}=${short(value, 26)} · kept` });
  }

  const rows = (trace?.linha_do_tempo ?? [])
    .map((row) => ({ row, at: Date.parse(row.quando) }))
    .filter((entry) => !Number.isNaN(entry.at));

  // The waterfall window: first stamp to the end of the last bar, so a 2 s
  // transaction does not vanish next to a 40 s command.
  const start = rows.length ? Math.min(...rows.map((entry) => entry.at)) : 0;
  const end = rows.length ? Math.max(...rows.map((entry) => entry.at + (entry.row.ms || 0))) : 0;
  const span = Math.max(1, end - start);

  const stamp = error
    ? 'falhou'
    : rows.length
      ? `fim ${rel(rows[rows.length - 1]!.row.quando)} · janela ${fmtDur(span)}`
      : 'sem linhas';

  const items: TimelineItem[] = rows.map(({ row }, index) => ({
    id: `${row.quando}#${index}`,
    label: row.o_que || row.fonte,
    source: row.fonte,
    start: row.quando,
    ms: row.ms ?? null,
    detail: detailOf(row),
    tone: traceTone(row.fonte, traceBad(row)),
    bad: traceBad(row),
  }));

  const avisos = trace?.avisos ?? [];
  const avisoRuim = avisos.some((aviso) => /FALHA/.test(aviso));
  const semAncora = !anchors.length && !anchorKey;

  return (
    <Section title="Rastro" contentClassName="hub-flush">
      <div className="hub-trace-head">
        <Select
          ariaLabel="anchor of the trace"
          className="hub-select"
          size="sm"
          value={anchorKey || null}
          onChange={(value) => onAnchor(String(value))}
          options={options}
          placeholder="nenhuma âncora recente"
          disabled={!options.length}
        />
        <span className="hub-stamp">{stamp}</span>
      </div>

      {trace ? (
        <MetaList
          className="hub-trace-meta"
          ariaLabel="trace coverage"
          items={[
            {
              value: (
                <>
                  <b>{trace.do_proxy || 0}</b> proxy
                </>
              ),
            },
            {
              value: (
                <>
                  <b>{trace.do_hub || 0}</b> eventos
                </>
              ),
            },
            {
              value: (
                <>
                  <b>{trace.do_entregas || 0}</b> entregas
                </>
              ),
            },
            { value: trace.correlacionado ? 'correlacionado' : 'um lado só' },
          ]}
        />
      ) : null}

      {error ? (
        <div className="hub-empty-row">{`rastro indisponível: ${error}`}</div>
      ) : (
        <Timeline
          className="hub-timeline"
          ariaLabel="trace waterfall"
          items={items}
          emptyLabel="nada na janela desta âncora"
        />
      )}

      {trace?.relacionadas?.length ? (
        <div className="hub-chips">
          {trace.relacionadas.map((related) => {
            const key = `${related.kind}=${related.valor}`;
            return (
              <Chip key={key} onClick={() => onAnchor(key)} title={key}>
                {`${related.kind}=${short(related.valor, 24)}`}
              </Chip>
            );
          })}
        </div>
      ) : null}

      {avisos.length ? (
        <NoteBlock className="hub-trace-notes" tone={avisoRuim ? 'danger' : 'neutral'}>
          {avisos.map((aviso, index) => (
            <div key={index}>{aviso}</div>
          ))}
        </NoteBlock>
      ) : null}

      {semAncora ? (
        <NoteBlock className="hub-trace-notes">
          o proxy ainda não extraiu id nenhum (tvdb, hash do torrent) — sem âncora não há rastro
        </NoteBlock>
      ) : null}
    </Section>
  );
}

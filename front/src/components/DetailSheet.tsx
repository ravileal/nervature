import { Badge } from '@ravileal/ui/components/Badge';
import { Drawer } from '@ravileal/ui/components/Drawer';

import type { ReactNode } from 'react';

/** What the graph hands to the sheet when a node is tapped. */
export interface DetailRow {
  label: string;
  value: ReactNode;
  icon?: string;
}

export interface DetailNode {
  title: string;
  kind: string;
  rows: DetailRow[];
  note?: string;
}

interface DetailSheetProps {
  node: DetailNode | null;
  onClose: () => void;
}

function DetailRows({ rows }: { rows: DetailRow[] }) {
  return (
    <div className="hub-detail-grid">
      {rows.map((row) => (
        <div key={row.label} className="hub-detail-row">
          <dt className="hub-detail-label">
            {row.icon ? <span className="hub-detail-icon" aria-hidden="true">{row.icon}</span> : null}
            <span>{row.label}</span>
          </dt>
          <dd className="hub-detail-value">{row.value}</dd>
        </div>
      ))}
    </div>
  );
}

export function DetailContent({ node }: { node: DetailNode }) {
  return (
    <div className="hub-detail">
      {node.note ? (
        <section className="hub-detail-section">
          <div className="hub-detail-section-title">Descrição</div>
          <p className="hub-detail-description">{node.note}</p>
        </section>
      ) : (
        <section className="hub-detail-section">
          <div className="hub-detail-section-title">Descrição</div>
          <p className="hub-detail-description hub-detail-description--empty">Sem descrição configurada.</p>
        </section>
      )}

      <section className="hub-detail-section">
        <div className="hub-detail-section-title">Informações</div>
        <DetailRows rows={node.rows} />
      </section>
    </div>
  );
}

export default function DetailSheet({ node, onClose }: DetailSheetProps) {
  return (
    <Drawer
      open={node !== null}
      onClose={onClose}
      placement="right"
      title={node?.title ?? 'Detalhes'}
      badge={
        <Badge variant="outline" tone="neutral">
          {node?.kind ?? 'item'}
        </Badge>
      }
      width={420}
    >
      {node ? (
        <DetailContent node={node} />
      ) : (
        <p className="hub-detail-description hub-detail-description--empty">Nenhum item selecionado.</p>
      )}
    </Drawer>
  );
}

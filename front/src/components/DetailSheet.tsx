import { Badge } from '@ravileal/ui/components/Badge';
import { Drawer } from '@ravileal/ui/components/Drawer';
import KVGrid from '@ravileal/ui/components/KVGrid';
import type { KVGridItem } from '@ravileal/ui/components/KVGrid';
import NoteBlock from '@ravileal/ui/components/NoteBlock';

/** What the graph hands to the sheet when a node is tapped. */
export interface DetailNode {
  title: string;
  kind: string;
  rows: KVGridItem[];
  note?: string;
}

interface DetailSheetProps {
  node: DetailNode | null;
  onClose: () => void;
}

/**
 * Bottom detail sheet — the shape the graph will open on a node.
 *
 * Today nothing opens it (the graph is a stub), but the placement, the header
 * badge slot and the key/value body are wired, so the graph only has to call
 * `setSelected(node)`.
 */
export default function DetailSheet({ node, onClose }: DetailSheetProps) {
  return (
    <Drawer
      open={node !== null}
      onClose={onClose}
      placement="bottom"
      title={node?.title ?? 'Node'}
      badge={
        <Badge variant="outline" tone="neutral">
          {node?.kind ?? 'node'}
        </Badge>
      }
      height="62vh"
    >
      {node ? (
        <>
          <KVGrid items={node.rows} columns={2} />
          {node.note ? <NoteBlock>{node.note}</NoteBlock> : null}
        </>
      ) : (
        <NoteBlock>no node selected</NoteBlock>
      )}
    </Drawer>
  );
}

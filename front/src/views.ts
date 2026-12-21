/** The views on one screen: graph, list, sequence, pipelines, queue and mesh. */
export type View = 'graph' | 'list' | 'seq' | 'pipelines' | 'queue' | 'mesh';

export const VIEWS: View[] = ['graph', 'list', 'seq', 'pipelines', 'queue', 'mesh'];

export function isView(value: string): value is View {
  return (VIEWS as string[]).includes(value);
}

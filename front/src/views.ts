/** The three views on one screen. `graph` is built in the next step. */
export type View = 'graph' | 'list' | 'seq';

export const VIEWS: View[] = ['graph', 'list', 'seq'];

export function isView(value: string): value is View {
  return (VIEWS as string[]).includes(value);
}

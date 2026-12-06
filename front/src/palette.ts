// Local colour names -> kit tokens.
//
// The vanilla page declared 11 colours twice: once as `:root` vars and again as
// a JS `COLORS` object, so a recolour was a two-place edit. Here every colour is
// a kit token and a component takes a `tone`, never a hex.
//
// Mapping (left = vanilla var, right = kit token), the values themselves live
// in the report and in kit `tokens.css`; the drift is what matters here:
//   --bg    -> --ui-bg        near  (darker in vanilla)
//   --card  -> --ui-surface   near  (bluer in the kit)
//   --card2 -> --ui-surface-2 near
//   --line  -> --ui-border    near
//   --txt   -> --ui-text
//   --mut   -> --ui-text-2
//   --ok    -> --ui-green     DRIFT: emerald -> green
//   --warn  -> --ui-amber     DRIFT: yellow -> orange
//   --bad   -> --ui-red       exact match
//   --off   -> --ui-text-3    DRIFT: lighter neutral in the kit
//   --hub   -> --ui-blue      DRIFT: stronger blue in the kit
//
// Tokens the page needed and the kit does not have: an "idle" neutral darker
// than any text tone (vanilla used it only on graph edges) and a dedicated "hub"
// blue. Both resolve to --ui-text-3 / --ui-blue.

import type { Tone } from '@ravileal/ui';

import type { StateKey } from './format';

/** State key from `stateOf` -> kit tone. */
export const TONE_OF: Record<StateKey, Tone> = {
  ok: 'success',
  warn: 'warning',
  bad: 'danger',
  off: 'neutral',
  unk: 'neutral',
};

export function toneOf(stateKey: string): Tone {
  return TONE_OF[stateKey as StateKey] ?? 'neutral';
}

/** Event origin tag (`activity` / `command` / `http`) -> badge tone. */
export const SOURCE_TONE: Record<string, Tone> = {
  activity: 'info',
  command: 'warning',
  http: 'success',
};

/** Trace row origin (`proxy` / `hub` / `entrega`) -> timeline tone. */
export const TRACE_TONE: Record<string, Tone> = {
  proxy: 'info',
  hub: 'success',
  entrega: 'warning',
};

/** The trace row that failed wins over its origin colour. */
export function traceTone(fonte: string, bad: boolean): Tone {
  return bad ? 'danger' : (TRACE_TONE[fonte] ?? 'neutral');
}

/** Sequence card tone: the worst delivery of the event, or neutral when it has none. */
export const RANK: Record<string, number> = { bad: 3, warn: 2, ok: 1, off: 0 };

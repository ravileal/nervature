# front — the Nervature control plane dashboard as a React app

The page that `src/dashboard.rs` embeds today is still `static/dashboard.html`
(vanilla). This package is the replacement: React 18 + `@ravileal/ui`, built by
Vite into **one self-contained HTML file**.

```bash
pnpm -C front install
pnpm -C front dev        # http://localhost:5173, talks to a hub on the same origin
pnpm -C front build      # vite build + scripts/inline.mjs -> front/dist/dashboard.html
pnpm -C front test       # vitest (format helpers + string-rendered views)
pnpm -C front exec tsc --noEmit
```

## Why the inline step

`static/dashboard.html` is compiled into the binary with `include_str!` and
served at `GET /`, so any front change is a Rust rebuild and the axum router
serves no static files. `scripts/inline.mjs` therefore folds the emitted JS
chunk and the single CSS file into the HTML: the result has no `<script src>`,
no `<link rel=stylesheet>`, no `modulepreload` and no absolute URL, and it works
from any path (`base: './'`). The script refuses to write the file if any of
those reappear.

The Rust side is not touched yet: `static/dashboard.html` keeps serving `/`
until the swap step.

## Behaviour that must not regress

- Three same-origin reads: `status` (whole screen), `flow?per_topic=&topic=`
  (only while the Sequence view is on screen) and `trace?<kind>=<value>` (only
  while an anchor is selected). No SSE, no WebSocket.
- A 10 s tick gated by `document.hidden`, an immediate reload on
  `visibilitychange`; the sequence and the trace ride that same tick behind a
  1.5 s guard so a user action never races it into two fetches.
- `localStorage`: `hub.view`, `hub.anchor`, `hub.seq.topic`, `hub.seq.per` —
  the same keys the vanilla page used, so a browser keeps its tab and anchor.
- Colours come from `--ui-*` tokens only (`src/palette.ts` holds the mapping);
  `src/app.css` is layout, breakpoints and nothing else.

## Layout

| file | role |
| --- | --- |
| `src/api.ts` | the three fetches and every JSON shape, copied from the Rust structs |
| `src/format.ts` | `esc`, `short`, `rel`, `uptime`, `stateOf`, `whenNext`, `lastResult`, `fmtDur`, `hhmmss` |
| `src/palette.ts` | local state key -> kit `Tone`, and the token mapping notes |
| `src/App.tsx` | state, polling, persistence; views are pure functions of the JSON |
| `src/components/GraphView.tsx` | **stub** — the next step replaces this one file |
| `src/components/DetailSheet.tsx` | bottom `Drawer` wired, waiting for the graph to open it |
| `src/__fixtures__/*.json` | payload samples the render tests use |

The views take props only, so `react-dom/server` can render them to a string:
`src/__tests__/render.test.tsx` counts rows against the fixtures with no DOM.

# OpenNTPD transport study

This directory is the self-contained static website for the OpenNTPD verbs
transport patchset.

- `index.html` is the English project page.
- `zh-CN/index.html` is its Simplified Chinese companion.
- `style.css` contains all page styling and responsive layouts.
- `imgs/openntpd-goblin.png` is both the mascot and favicon.
- `openntpd-artifacts/` contains the compact validation bundle: raw
  observations, transport events, configuration, inventories, summaries, and
  plots from experiment `20260902T010900Z-cd88ff`.

The pages have no build step. Serve this directory with any static HTTP server,
or open `index.html` directly in a browser. The site documents the
`raw_udp` and `rdma_ud` implementations, their integration with OpenNTPD,
configuration, lifecycle, and known support boundaries. Measurements appear
only as validation evidence. The measurements report is included in
`openntpd-artifacts/report.md`.

The reported offsets are measured relative clock offsets and estimator
residuals. This experiment did not use an independent timing reference and
does not claim absolute UTC accuracy.

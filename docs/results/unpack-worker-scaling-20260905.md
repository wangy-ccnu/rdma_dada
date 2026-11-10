# Production unpack worker-count evidence

The controlled 1/2/4-parser comparison is selected in
[`accepted-results.json`](accepted-results.json). Exact suite IDs are:

- 1 parser: `unpack-30.2505Gbps-60s-20260905T084505Z` (performance failure).
- 2 parsers: `unpack-30.2505Gbps-60s-20260905T075730Z` (PASS).
- 4 parsers: `unpack-30.2505Gbps-60s-20260905T081600Z` (PASS).

Read the catalog's immutable `runs/*.json` for measurements, identities and
count closure. Current HF location lookup and evidence adjudication rules are
defined in [`README.md`](README.md); this page does not duplicate result tables.

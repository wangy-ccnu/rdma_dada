# Accepted Test Evidence

`accepted-results.json` is the small, Git-tracked index of test suites that the
user has explicitly selected as durable project or publication evidence. It is
not a copy of runtime logs and it is not an assertion that every selected suite
passed: a reproducible failure boundary may also be accepted as evidence.

The authoritative runtime artifacts remain under the ignored local
`test-results/suites/<suite-id>/` directory. Entries in this file are copied
only from a verified generated catalog by `scripts/task8c_catalog.py promote`.
Do not edit catalog entries manually, and do not promote a suite without the
user's explicit approval. Each promoted item also retains the verified
`origin` object, including the source host and exact absolute remote suite
path, so the selected evidence remains externally traceable after runtime
catalogs are cleaned or moved.

HF results are physically grouped under `/home/user/wy/test-results/`.
After relocation, the current path for a historical `origin.remote_suite_root`
is recorded in `/home/user/wy/test-results/locations.json`: use the longest
matching `old` prefix and retain the remaining suffix under `new`. This is a
lookup map, not an automatic redirect. Preserve frozen origins and suite bytes;
the readable parent contains the original suite-ID directory used by importers.

The production unpack 1/2/4-parser comparison is selected in
`accepted-results.json`. Query the exact suite IDs there and read their compact
run JSON for service times, CPU cost, headroom and count closure; do not
reconstruct measurements from a second prose summary.

`accepted-module-results.json` is the separate tracked discovery index for
three-repetition CPU/CUDA numerical module suites. These suites have no
rate-point topology and are imported under
`test-results/module-suites/<suite-id>/` with
`scripts/module_numerical_suite.py`. Only the runner's `promote` command may
update this index; reporting tasks then read the indexed compact JSON rather
than reconstructing numerical claims from prose or build logs.

## Evidence adjudications

`evidence-adjudications.json` records interpretation corrections without
modifying immutable suite artifacts. Reporting tasks must look up the exact
`suite_id` before using a suite. An adjudication applies only when its
`summary_sha256` and `suite_manifest_sha256` match the imported catalog entry;
a hash mismatch invalidates the override and must be reported rather than
guessed around.

When a matching adjudication exists, report `effective_test_result` and
`decision` as the accepted interpretation while retaining
`original_test_result` as historical runner output. Continue reading all
measurements from the original `runs/*.json` and evidence logs. Never edit the
original `summary.json`, regenerate its manifest, or silently replace its
recorded result.

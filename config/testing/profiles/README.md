# Single-instance comparison profiles

These profiles support `scripts/task8c_rate_point.py`; they are not deployment
defaults for the multi-server controller. Multi-server placement belongs in its
deployment configuration, not a copy of these historical test settings.

Load with `--baseline-profile`; changes require `--experiment-name` and are
recorded before resources are created. Keep CPU roles, NUMA, queue/ring geometry,
preparation and source ports explicit. Full/GPU cases also require GPU and sink
placement. Do not silently substitute scheduler defaults.

- `qths1-unpack-30gbps-60s-v1.json`: historical ingress/unpack baseline.
- `qths1-unpack-30p2505gbps-60s-a469-v1.json`: A469 upstream baseline extracted
  from the accepted Full Power suite; covers receiver/raw/unpack, not GPU acceptance.

Preserve baselines used by retained results. A new profile must cite verified
PASS evidence through `source_result`, not a chat summary or dry run. With no
baseline, `bootstrap-<pipeline-stage>-v1` creates only a candidate until accepted.
Keep one reusable profile per distinct baseline; per-run overrides and results
belong in the ignored suite directory, not new date/rate-specific profile copies.

# rdma2dada

Implemented ingest application and current Linux integration-test entry point.
It consumes the compiler-generated `resolved_observation.json`, validates its
identity and derived geometry, publishes the matching RAW DADA header, receives
fixed RoCE/UDP frames, strips the 42-byte network header and writes complete raw
records to the configured PSRDADA ring.

```bash
rdma2dada --plan artifacts/resolved_observation.json
```

Receiver device, destination MAC/IP/port, raw ring key, record size and block
geometry come only from the resolved plan. `--recv-wr-num`, `--poll-batch`,
`--poll-cpu`, `--debug` and `--diagnostics` do not override that geometry.
`--preflight-only` validates the plan and receiver device without accessing the
ring.

`--diagnostics raw-ring-wait` enables `receiver_raw_wait` JSON lines on stdout
from the existing main thread, with UTC and monotonic timestamps, accepted and
published record counts, published block count, and successfully reposted WRs.
Acquisition totals and maxima include calls that have returned; an acquisition
still waiting for a PSRDADA block is reported separately with its monotonic start
and elapsed time. Sampling runs once a second after startup and snapshots the
counters before and after shutdown. This option is off by default.

## NIC flow filtering: current behavior and deferred extension

The current RAW_PACKET flow matches IPv4/UDP traffic by destination MAC,
destination IPv4 and destination UDP port. Those destination values come from
the observation configuration, but the choice of fields to match is fixed in
code:

- Destination MAC/IP/UDP-port masks are all ones: exact matching.
- Source MAC/IP/UDP-port values and masks are all zero: wildcard matching,
  not matching a sender whose address is zero.
- Observation configuration and receiver CLI do not expose source filters or
  selectable match masks. Packets from any source satisfying the destination
  rule can reach the same receive queue; this is not a configured-Station
  whitelist. Station participation and Station-ID-to-A-axis mapping are handled
  downstream by unpack.

`BuildDestinationUdpFilter` in `src/io/rdma/receive_policy.cpp` constructs these
fixed masks. `create_flow` in `src/io/rdma/verbs_context.cpp` transfers both source
and destination values/masks into the NIC flow specifications. The lower-level
structure already contains source fields, but they are not user-configurable.
These rules select traffic; they do not perform rate limiting or congestion
control.

Deferred direction (not implemented): separate receiver endpoint configuration
from an observation/test-selected flow-match policy, allowing exact matching or
wildcarding of source and destination MAC/IP/UDP-port fields. Keep the current
destination-only policy as the backward-compatible default. If multiple sender
rules are supported, match conditions within a rule are ANDed and rules are
ORed into the same QP/CQ; these identify physical sender endpoints, not individual
Station IDs. Hardware support, flow-handle cleanup and positive/negative filter
tests must be validated before accepting that extension. Existing performance
results remain evidence of the current destination-only policy.

A single RAW_PACKET QP/CQ and receive thread use exactly two SGEs per WR. SGE0
receives the fixed 42-byte Ethernet/IPv4/UDP header into scratch memory; SGE1
receives one VDIF record directly into one of two outstanding PSRDADA blocks.
There is no packet-to-ring memcpy and no legacy copy/SPSC or multi-QP mode.

正确长度的 completion 保留对应 VDIF slot。错误长度会将该 slot 清零；连续 16 个
错误长度包或任何 CQ/WR/repost 错误会终止 transfer。有限 transfer 只发布连续完成的
完整 record 前缀，随后发送 PSRDADA EOD。正常无错误结束必须满足
`accepted=published`。

正常停止采用固定 1 秒 receiver drain：停止请求后继续轮询 CQ、发布 raw block 并
重投递 WR，达到单调时钟 deadline 后才提交 partial tail 和 EOD。drain 只记录
`drain_duration_ns`、`completions_after_stop` 和 `exit_reason` 三个汇总字段；不会在
稳态每包路径增加时间戳或日志。

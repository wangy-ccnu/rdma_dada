# 项目状态

更新：2026-10-28。多服务器功能目标分支为 `codex/multi-server-observation`；
direct compute/NT 在 `codex/unpack-direct-compute-window` 开发，代码已合入前者。

## 已完成与限制

| 范围 | 已有证据 | 不代表 |
| --- | --- | --- |
| 全局配置、部署校验、权重切片、实例 bundle | 配置与服务器门禁通过；使用方法见[配置指南](control/configuration.md) | 实际多实例持续处理通过 |
| 控制器、SSH transport、主机监管 | 离线控制、构建及无数据流门禁通过；接口见[生命周期](control/lifecycle.md) | 真实四实例故障/停止/重连矩阵通过 |
| qths2 NT/direct-compute-ring unpack | A469/F4/P1，约30G，prep1s，60s×3 measured、无warm-up；三轮通过 | GPU Full、最大速率或默认 memcpy 路径通过 |

NT unpack 的参数、计数、限制与权威结果路径统一见
[机器可读验收摘要](control/evidence/unpack-nt-acceptance-20261026.json)。
原始结果在独立结果目录，不放入 Git；不再复制逐轮表、清理台账或测试文件清单。
单实例历史 Full 和 GPU 结果不能替代四实例验收。
论文结果索引在 `codex/pipeline-architecture` 的 `docs/results/` 维护，
本分支不复制该索引；单实例诊断runner和必要基线仍保留供对照测试使用。

HF结果按类别实际保存于 `/home/user/wy/test-results/`；历史路径到现址的唯一定位表为
`/home/user/wy/test-results/locations.json`，按最长旧路径前缀查询，并非自动跳转。

## qths2 unpack：直写与NT对照（论文查询入口）

[精简机器可读对比](control/evidence/unpack-copy-comparison-20261029.json)保存三组各三轮的
计数、耗时、模式、源码/二进制身份、本地/HF suite路径及原始manifest/run/evidence哈希。

边界为senders → RDMA → raw → unpack → compute → dbnull，不含GPU或落盘。

| 组别 | 路径 | 第1轮缺包率 | 第2轮 | 第3轮 | 结果/清理 |
| --- | --- | ---: | ---: | ---: | --- |
| A | window-copy + memcpy | 83.6877% | 83.7111% | 82.8049% | 三轮PERFORMANCE_FAIL / PASS |
| B | direct-compute-ring + memcpy | 8.0173% | 8.0296% | 8.1264% | 三轮PERFORMANCE_FAIL / PASS |
| C | direct-compute-ring + non-temporal | 0% | 0% | 0% | 三轮PASS / PASS |

## 最近数据流结果

2026-10-27三组对照均为名义60s×3（整包对齐60.000256s），无warm-up/preparation。
A125、P1、B2、Power＋128倍MEAN、1MHz；每实例2个parser workers、2个CUDA slots，
raw8/compute48/output48，排序窗口27 blocks、判缺失阈值416 groups；算法未改。
qths1双GPU分配F4＋4，四实例分配F4＋4＋4＋3。下表速率为UDP数据率，不是物理线速。

| 测试与权威入口 | 速率 | 逐轮结果 | 用途 |
| --- | --- | --- | --- |
| [qths1双GPU WR64](../.staging/qths1-only-60s-results-20261027T111012Z/result.json) | 每路8.0625Gb/s | 三轮PRODUCT_FAIL；GPU0/1缺包528/482、605/668、702/752 | 保留WR修改前对照；receiver与unpack计数一致，输出含补零 |
| [qths1双GPU WR1024](../.staging/qths1-wr1024-60s-results-20261027T120209Z/result.json) | 每路8.0625Gb/s | 三轮PASS，零缺包 | 同拓扑仅修改WR后的三轮验收通过 |
| [两服务器四GPU WR1024](../.staging/four-wr1024-60s-results-20261027T121832Z/result.json) | 前两轮实测合计约30.25Gb/s | PASS / PASS / INPUT_FAIL | 前两轮可复用；整体未满足三轮验收，第三轮仅作启动失败证据 |

通过轮次每实例sender=receiver=unpack=14,648,500包，missing/late/duplicate=0，
GPU各3663块、EOD闭合。F4输入/输出60,000,256,000/15,000,064B，
F3为45,000,192,000/11,250,048B。各轮清理PASS，两台临时权限均撤销。
源/二进制身份、实际argv、配置、逐轮计数、门禁和清理证据留在各结果目录，不另建重复报告。
原receiver CQ/PD释放告警仍存在；WR对照不能单独证明具体丢包机制或最大速率。

此前四实例WR64的16.777728s结果仍供问题回溯，不与60s三轮混算：
[27/416首轮](../.staging/window27-normal-results-20261027T034553Z/results/summary-1.json)、
[第2/3轮](../.staging/normal23-results-20261027T043150Z/results/summary-1.json)，三轮均缺包。

## 未完成

1. **四实例正常观测三轮验收。** 最新第三轮先记录qths2 GPU1启动被拒，提示原定
   future UTC/duration与READY条件不满足；控制器停止其他实例，随后health采集到对应sender
   的Connection refused并包装为SenderFailure。保留原INPUT_FAIL，不作为吞吐失败。
   HF事件是回复收到时刻，远端拒绝/退出精确时刻未知；第三轮不能补造60s计数。
   120秒为计划提前/间隔，不是已验证启动上界。未补跑或修改启动逻辑。
2. **其他五个真实控制场景。** 准备失败回滚、正常停止、强制停止、实例故障和恢复查询未由
   本轮normal-only执行；预生成这些场景的配置不等于已测试。并发停止/重连回归仍有
   预期`INTERRUPTED`却返回`FAILED`的问题，用户暂缓处理；见
   [原门禁记录](../.staging/nt120-server-results-20261026/result.json)。
3. **实时业务监测和 Web/CLI 操作界面尚未实现/验收。**
   所需进度与安全边界见[后续接口约束](control/lifecycle.md#pending-monitoring-and-ui-contracts)。
   P3 的一次性 first-output 标记不是实时监测。
4. **额外边界未验证。** 本轮通过实例已记录48块compute ring的CUDA注册和GPU计数，
   但不等于独立NUMA页驻留采样、额外库故障注入或最大稳定速率验收。

后续只补变更影响的测试，不因文档或界面变动重跑历史性能实验，不另造第二套 runner。
测试要求见[验收规则](agents/testing.md)，调用见[tests](../tests/README.md)。

## 开发与远端隔离

- 保留 `codex/pipeline-architecture`、GPU/接收消融分支及其脏修改；未经批准不合并、
  rebase 或回移。共同修复独立审查、分别验证，用户决定 commit/push/merge。
- 多服务器功能源码使用 `/home/user/wy/rdma_dada-multiserver`，构建放
  `/home/user/wy/build-multiserver/`，运行目录为
  `/home/user/wy/multiserver-runs/<run_id>/`，结果放
  `/home/user/wy/task8c-multiserver-results/`；不覆盖论文 canonical 源码或旧结果。
- 目录隔离不等于硬件隔离。远程运行前核对共享 NIC/CPU/GPU/RAM/IPC，论文补测优先，
  不停止或清理其他任务。功能结果不自动提升到论文 accepted catalog。

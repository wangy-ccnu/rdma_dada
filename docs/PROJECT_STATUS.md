# 项目状态

更新：2026-10-26。多服务器功能目标分支为 `codex/multi-server-observation`；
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

## 未完成

1. **四实例 P3 验收未通过。** 最后 A125 正常场景中，qths1 两个 unpack
   因 window pressure 退出，qths2 完成但缺包；清理通过，其余17场未运行。
   四实例 Full、故障隔离、人工停止和断连恢复仍须由现有版本化 runner 验证。
   先处理用户要求的120秒调度：当前 fixture 仍要求 lead600–900秒、slot600–800秒，
   不能只改指南数字便宣称已支持。
2. **实时业务监测和 Web/CLI 操作界面尚未实现/验收。**
   所需进度与安全边界见[后续接口约束](control/lifecycle.md#pending-monitoring-and-ui-contracts)。
   P3 的一次性 first-output 标记不是实时监测。
3. **direct48 的额外边界尚未验证。** 48块 compute ring 的 CUDA 注册/GPU持块、
   独立采样的NUMA页驻留、已编写生命周期案例之外的实际库故障注入，以及
   严格 matched comparison/最大速率均未由本次 unpack 验收建立。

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

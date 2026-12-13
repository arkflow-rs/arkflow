# Tasks：polish-release-hotpath

## Phase 0：前置核对

- [ ] 0.1 基于最新 main（20b64a09）开工，核对 7 处安装命令 tag、release.yml 现状、SQL 池/DLQ 耗尽/file 输入源码定位偏移

## Phase 1：发版链路 P0 止血（release-engineering）

- [ ] 1.1 镜像/Helm tag 对齐：7 处官方安装命令改为真实存在的 `v*` tag（或镜像发布同步双 tag）；Helm 默认 tag 裸装可拉取 + `helm template` 一致性校验
- [ ] 1.2 release.yml 修复：退役 runner 替换（D1 矩阵）+ `:191` 条件逻辑修复（打 tag 产真资产）+ `workflow_dispatch` 干跑演练步骤
- [ ] 1.3 `cargo publish --dry-run` per-PR CI 门禁（防 workspace 继承字段类回归）
- [ ] 1.4 PyPI/crates.io 诚实门禁（D2）：A2 文档收敛（删空头 pip install，改实证命令）+ CI 文本校验门禁；A1 真实发布（PyPI OIDC / crates.io 同步）作为发版冲刺项并行
- [ ] 1.5 干跑演练验收：`workflow_dispatch` 触发产出四矩阵真资产 + 安装命令逐条实测可拉取（含 Helm 裸装）
- [ ] 1.6 提案 3 D4 对齐注明：arm64 镜像已随 PR #1457 合入

## Phase 2：引擎热路径（component-config-honesty / input-durability）

- [ ] 2.1 SQL 池可配：pool_size（缺省 4）/memory_limit_bytes/query_timeout（serde default 零破坏）+ 池占用 gauge
- [ ] 2.2 大 batch + CROSS JOIN 压测：memory_limit 生效断言（OOM 转结构化错误不挂进程）+ 既有 SQL 测试回归
- [ ] 2.3 DLQ 耗尽定性落盘：at-least-once 源不丢 / NoopAck 源如实声明丢失；`dlq_retry_exhausted` 指标暴露 + 测试
- [ ] 2.4 file 组件定性：spec 与文档明示一次性批读取语义（NoopAck/无 offset/无轮转/重连重读）+ `file_tail` 独立组件规划记录（不实施）
- [ ] 2.5 `openspec validate --strict` + 全量测试 + 红线五条复查

## ADDED Requirements

### Requirement: 容器镜像与 Helm 默认 Tag 对齐

官方安装动线 SHALL 只指向真实存在的资产：

- 7 处官方安装命令引用的 GHCR 镜像 tag SHALL 对齐真实存在的 `v*` tag（或建立镜像发布与版本 tag 同步双 tag 机制）——逐条实测可拉取；
- `deploy/charts/arkflow` 默认 tag SHALL 修正为裸装即可拉取（SHALL NOT 出现 `ImagePullBackOff`），并 SHALL 补 `helm template` 渲染与镜像拉取一致性校验；
- `linux/arm64` 多架构镜像已随 PR #1457 合入，安装文档 SHALL 与之对齐（polish-facade-distribution D4 提及项对齐注明，不重写该提案）。

#### Scenario: 安装命令逐条可拉取

- **WHEN** 逐条执行官方文档的 7 处容器安装/运行命令
- **THEN** 全部成功拉取真实 tag 并启动，零 ImagePullBackOff、零不存在 tag

### Requirement: Release 真资产闭环与诚实发布门禁

发布流水线 SHALL 产出真资产并诚实披露分发面：

- **runner 修复**：`release.yml` SHALL 替换已退役的 `macos-13`/`macos-14` runner（darwin aarch64 用现役原生 runner、darwin x86_64 用现役 runner 交叉编译 `x86_64-apple-darwin`，支持矩阵与替代决策显式写入 workflow 注释），修复 `release.yml:191` 条件逻辑——打版本 tag SHALL 产出多平台二进制真资产上 GitHub Release（SHALL NOT 复刻 0 资产）；
- **发布干跑**：SHALL 提供 `workflow_dispatch` 发版干跑演练步骤（不发版验证全链）；
- **publish 门禁**：`cargo publish --dry-run` SHALL 进 per-PR CI 门禁（防 workspace 继承字段类回归静默潜伏）；
- **诚实发布门禁（二选一满足即为发版合格）**：**A1** 打通真实发布（PyPI OIDC trusted publishing / crates.io 版本同步），或 **A2** 未上架前 README/文档 SHALL 删除 `pip install arkflow` 类空头命令（改为源码构建与 Release wheel 实证命令）且 SHALL 加 CI 文本校验门禁防回归。SHALL NOT 在未上架状态下保留任何不可执行的安装命令。

#### Scenario: 干跑演练产真资产

- **WHEN** `workflow_dispatch` 触发发版干跑
- **THEN** 四平台二进制 + SHA256SUMS 真实产出上 Release（或演练产物区），逐平台资产非空；cargo publish dry-run 在 CI 每个相关 PR 运行

#### Scenario: 空头命令门禁拦截

- **WHEN** 文档重新出现 `pip install arkflow` 而 PyPI 未上架
- **THEN** CI 文本校验门禁失败，SHALL NOT 合入

### Requirement: file 输入一次性语义定性

`file` 输入组件 SHALL 在组件 spec 与文档中明确定性为**一次性批读取器**：`NoopAck`（无确认语义）、无 offset 持久化、无日志轮转处理、重连/重启全量重读（下游 SHALL 自行去重或使用幂等输出）。该定性 SHALL 如实呈现（component-config-honesty 既有诚实口径），SHALL NOT 在文档中暗示 tail/watch/断点续读能力。支持持久化 offset 与日志轮转的流式文件采集 SHALL 规划为**独立新组件 `file_tail`**（留后续小版本，SHALL NOT 阻塞本轮；既有 file 组件 SHALL NOT 做混合语义改造）。

#### Scenario: 定性文档可查

- **WHEN** 查阅 file 组件文档页
- **THEN** 首段明示一次性批读取四项定性（NoopAck/无 offset/无轮转/重连全量重读）与「需要 tail 语义请关注 file_tail 规划」引导

## ADDED Requirements

### Requirement: 本地平面状态归一化与在线节点计数

本地平面（local plane）节点状态枚举 SHALL 与 Hub 平面同构归一化：`running → online`、`stopped → offline`（对齐 Hub 既有 `online/stale/offline/draining` 语义，add-diff 后本地 SHALL NOT 再产生 `running`/`stopped` 原值）。`SystemResource` SHALL 新增 `online_nodes` 字段（当前在线节点计数）。**Breaking 影响与兼容期显式声明**：旧消费方硬编码 `running` 的 SHALL 迁移；本提案配套前端兜底 `online || running` 双识别一个版本周期，兼容期后移除兜底。契约测试 SHALL 锁定「本地单机健康 = online_nodes 1/1」。

#### Scenario: 本地单机健康不再标红

- **WHEN** 本地平面单节点健康运行时请求 `/system` 与总览
- **THEN** 节点态为 `online`、`online_nodes=1`，总览页呈「在线节点 1/1」健康态，SHALL NOT 标红

#### Scenario: 兼容期双识别

- **WHEN** 兼容期内前端收到遗留 `running` 值
- **THEN** 前端按 online 兜底识别；兼容期结束移除双兜底后仅接受归一化枚举

### Requirement: 审计过滤汇总与 Rollout 批次契约

- **审计过滤**：`GET /audit` SHALL 支持 `outcome`（枚举）与 `from_ms`/`to_ms` 时间范围过滤参数；
- **审计汇总**：SHALL 新增 `GET /audit/summary`（时间窗内 GROUP BY action,outcome,failure_code 的聚合计数）；
- **重派退避与采样**：引擎流操作失败的自动重派 SHALL 补指数 backoff；审计写侧对同 action+同 failure_code 连续失败 SHALL 聚合为计数行（标注「同类 N 条」），SHALL NOT 逐条刷屏（根治体检实测 196 条同质失败）；
- **Rollout 批次契约**：rollout 响应 SHALL 派生 `total_batches` 与 `completed_batches` 字段（修复 0 基游标导致的「第 2/1 批」分母错），前端批次公式 `min(当前批, total)` 消费；
- **版本内容契约**：SHALL 新增 `GET /configuration/versions/{id}/content` 返回该版本脱敏后完整配置内容（凭据字段按 safe-display 既有规则脱敏），供发布详情与发布前 unified diff 前端计算。

#### Scenario: 审计聚合不再刷屏

- **WHEN** 某流操作连续失败 196 次后查询审计
- **THEN** 呈现为聚合计数行（同类 196 条）而非 196 条逐条记录；summary 端点可按 action/outcome 汇总

#### Scenario: 批次分母正确

- **WHEN** rollout 执行到第 2 批（共 3 批）
- **THEN** 响应 total_batches=3、completed_batches=1，前端呈现「第 2/3 批」

#### Scenario: 版本内容可取

- **WHEN** 请求存在版本的 content 端点
- **THEN** 返回脱敏完整配置（凭据字段已脱敏），前端可计算与当前草稿的 unified diff

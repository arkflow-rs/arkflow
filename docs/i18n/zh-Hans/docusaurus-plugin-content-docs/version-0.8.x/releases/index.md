---
sidebar_position: 1
description: ArkFlow 的发布说明与升级指引。
---

# 发布说明

本节记录每个 ArkFlow 版本的用户可见变更，以及在滚动升级前需要处理的升级
步骤与破坏性变更。仓库中的
[CHANGELOG.md](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md)
是完整记录；这里的页面是面向任务的摘要。

## 版本

| 版本 | 新特性 | 文档快照 |
| --- | --- | --- |
| [0.8.0（当前稳定版）](/zh-Hans/docs/releases/0.8.0) | `arkflow-agent` MCP 独立发行包、可搬迁内置 Python 运行时、Linux DWARF 瘦身、输入结束水位线修复 | [0.8.x](/zh-Hans/docs/0.8.x/) |
| [0.7.0](/zh-Hans/docs/releases/0.7.0) | 上一发行系列——舰队加固、每节点身份、特性门控构建、持久 DLQ、Iceberg 输出 | [0.7.x](/zh-Hans/docs/0.7.x/) |
| 0.6.x | 上一发行系列 | [0.6.x](/zh-Hans/docs/0.6.x/) |
| 0.5.x | 历史版本 | 0.5.x |
| 0.3.x | 历史版本 | 0.3.x |
| 0.2.x | 历史版本 | 0.2.x |

更早的快照（0.6.x 及以前）以英文优先。current 树、0.8.x 与 0.7.x 随附 zh-Hans 译文。

## 如何阅读发布页

每个发布页说明：

- **新特性**——按领域分组的用户可见能力。
- **破坏性变更**——需要处理行动的配置键、默认值或行为。
- **升级步骤**——支持的来源版本与确切顺序。
- **弃用项**——仍可用但后续会移除的内容。

版本下拉框用于切换文档快照。只存在于 current 树的页面尚未发布；依赖它之前
请先查发布页。

## 相关页面

- [兼容与升级矩阵](/zh-Hans/docs/reference/compatibility)
- [版本策略](/zh-Hans/docs/reference/versioning)
- [路由迁移表](/zh-Hans/docs/migration/routes)

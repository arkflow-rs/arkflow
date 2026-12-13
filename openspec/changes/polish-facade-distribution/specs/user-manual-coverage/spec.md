## ADDED Requirements

### Requirement: examples 使用者覆盖与一键本地 Console 入口

手册与示例面 SHALL 覆盖新用户第一天动线：

- **examples 总表入册**：`examples/README.md` 分层总表（quickstart 零依赖 / scenarios 需外部服务 / internal-smoke 非用户示例）SHALL 在文档站与仓库 README 双向引用（release-engineering 域分层治理的文档面）；
- **一键本地 Console 入口**：手册快速开始 SHALL 提供「10 秒拉起引擎 + Hub + Console + 演示流」的单命令入口（`docker compose -f deploy/local-console.yaml up`，见 control-plane-deployment 域）并标注镜像架构现状；
- **手册与示例同源**：手册引用的示例路径 SHALL 与 `examples/` 分层一一对应，SHALL NOT 引用已迁移的旧路径。

#### Scenario: 手册示例零断链

- **WHEN** 按「第一天动线」依次执行手册引用的示例命令
- **THEN** 全部示例可复跑（依赖标注如实），零旧路径断链

## ADDED Requirements

### Requirement: 一键本地 Console 编排

仓库 SHALL 提供 `deploy/local-console.yaml`（docker compose 单文件）：单条命令 `docker compose -f deploy/local-console.yaml up` SHALL 拉起引擎 + Hub + Console 三服务与零外部依赖演示流（generate→json_to_arrow→输出），完成时 SHALL 打印 Console 访问地址，**SHALL NOT 要求用户手动编辑任何 YAML**（engine 内置演示流配置由 compose 挂载注入）。各服务 SHALL 配 readiness 健康检查（全绿才算 up）；compose 文件 SHALL 随仓库分发、纳入起容器验证（CI 可选门控、本地必跑文档化）；文档 SHALL 标注当前镜像架构支持现状（arm64 多架构属另一在途项）。

#### Scenario: 十秒三服务起全

- **WHEN** 在装有 docker 的机器执行单条 compose 命令
- **THEN** 三服务 readiness 全绿、Console 地址打印、演示流数据可见（浏览器打开 Console 即见流），零手动 YAML 编辑

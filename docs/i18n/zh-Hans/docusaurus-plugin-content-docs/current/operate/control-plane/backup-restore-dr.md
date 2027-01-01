---
sidebar_position: 12
description: 备份、恢复并演练控制面灾难恢复。
---

# 备份、恢复与灾难恢复

Hub 的持久状态（节点、Job、版本、intent、操作、rollout、审计、凭据）存放在
一个存储中：SQLite 文件或 PostgreSQL 数据库。`arkflow-server backup` 与
`restore` 是离线命令，只复制该存储，从不联系运行中的 Hub。

**适用场景：** 升级前、HA 拓扑变更前、按计划做灾难恢复，或从零重建 Hub。

**影响面。** 两个命令都是离线的。要获得一致快照，请停止对存储的写入；对正在
写入的 SQLite 存储执行 `backup` 可能行数校验失败，但不会残留部分文件。
`restore` 要求目标存储为**空**，且所有指向它的 Hub 已停止。

## 前置条件

- 使用与当前存储 schema 匹配、支持这些命令的服务端。v0.6.0 不支持这些命令，新版打开旧 SQLite 可能先迁移；准备升级或回滚时，先按[跨版本步骤](/zh-Hans/docs/releases/0.7.0)获取能用旧版恢复的原生备份。
- 对来源存储的读权限，以及对快照路径的写权限。
- 已存在的 PostgreSQL 目标数据库（工具不会创建数据库）。

## 备份

```bash
# SQLite 来源
arkflow-server backup --from /var/lib/arkflow/hub.sqlite \
                      --to /backups/hub-$(date +%F).sqlite

# PostgreSQL 来源
arkflow-server backup --from postgres://user:pass@db/hub \
                      --to /backups/hub-$(date +%F).sqlite
```

无论来源后端是什么，快照**始终是 SQLite 数据库文件**。目标文件必须不存在；
命令拒绝覆盖。

一致性语义：

- **SQLite**——在存储 actor 的串行连接上执行 `VACUUM INTO`：捕获的行数与
  文件复制共享同一锁窗口。
- **PostgreSQL**——每张表都在同一个 `REPEATABLE READ` 事务中读取，因此快照
  反映单一时间点。长读会持有 MVCC 快照；请安排在低峰期备份。

使用与存储模式版本一致的 Hub 二进制文件，**离线**检查已经生成的备份：

```bash
arkflow-server backup inspect --from /backups/hub-2026-12-05.sqlite
```

该命令只读检查 SQLite 文件，列出存储模式版本和备份工具复制的各表行数，不输出
任何行内容。请传入独立快照文件，不要传入运行中的数据库或数据库 URL。
非零退出码表示检查失败；检查成功只说明可以读取，**不代表恢复成功**。
请按下文在空存储中演练恢复。

也可以单独检查 SQLite 完整性：

```bash
sqlite3 /backups/hub-2026-12-05.sqlite 'PRAGMA integrity_check;'
sqlite3 /backups/hub-2026-12-05.sqlite \
  "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'cp_%';"
```

## 恢复

```bash
# 恢复到 SQLite
arkflow-server restore --from /backups/hub-2026-12-05.sqlite \
                      --to /var/lib/arkflow/hub-restored.sqlite

# 恢复到 PostgreSQL(数据库必须已存在且为空)
arkflow-server restore --from /backups/hub-2026-12-05.sqlite \
                      --to postgres://user:pass@db/hub-restored
```

规则：

- **先停止所有指向目标的 Hub。** 恢复不是在线操作，不会与运行中的进程协调。
- 目标必须为空。向已有数据的存储恢复会被拒绝，而不是合并。
- 会校验行数；不匹配时以非零码退出，必须视为恢复失败。
- 支持双向跨后端恢复（SQLite 快照 → PostgreSQL，以及反向）。

## 验证

1. 用正常凭据对恢复后的存储启动一个 Hub。
2. `GET /api/v1/system` 返回预期身份与 HA 角色。
3. `GET /api/v1/jobs` 与 `/nodes` 显示预期记录；一次 dry-run Job 操作成功。
4. 检查审计尾部，并验证一个凭据（托管令牌或静态 operator 令牌）。
5. 确认恢复后的 schema 版本与运行中二进制期望的一致。

## 灾难恢复演练

每季度在临时环境执行：

1. 用 `backup` 取一份新快照。
2. 恢复到空的临时存储。
3. 用临时 operator 令牌对临时存储启动 Hub。
4. 验证健康/就绪、Job、节点、审计，以及一次只读 API 调用。
5. 记录从开始恢复到验证完成 Hub 的时间。

只检查文件存在的演练不算演练。真正容易失败的是恢复后启动这条路径。

## 回滚

备份/恢复没有原地回滚：快照不可变。要撤销一次恢复，把上一份快照恢复到另一个
空存储，并让 Hub 指向它。每次升级与 HA 拓扑变更前都至少保留一份快照。

## 失败模式

| 症状 | 原因 | 修复 |
| --- | --- | --- |
| `snapshot file already exists` | 目标路径已存在 | 换新路径；绝不覆盖快照。 |
| 行数校验失败 | SQLite 备份期间存储被写入 | 停止写入后重试。 |
| `restore` 拒绝目标 | 目标非空 | 使用全新存储或数据库。 |
| PostgreSQL 连接失败 | 数据库不存在/不可达 | 创建数据库并检查凭据/网络。 |
| 恢复后 Hub 启动但 Job 缺失 | 快照错误或复制不完整 | 重新恢复；用 `cp_*` 表计数核对。 |

## 相关页面

- [控制面部署：备份与恢复](/zh-Hans/docs/operate/control-plane/deploy)
- [Hub HA 与故障切换](/zh-Hans/docs/operate/control-plane/ha-and-failover)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
- [0.7.0 升级步骤](/zh-Hans/docs/releases/0.7.0)

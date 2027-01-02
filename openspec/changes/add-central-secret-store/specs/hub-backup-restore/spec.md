## ADDED Requirements

### Requirement: Secret Store 表随备份/迁移保留

共享表拷贝顺序（迁移与备份/恢复共用）SHALL 包含 `cp_secrets`、`cp_secret_versions` 与 `cp_secret_grants`，使 SQLite→PostgreSQL 迁移或备份/恢复往返保留 secret 元数据、密文、nonce、key_id、被包裹的 DEK、版本与授予。恢复后使用同一 KEK key ring 时解析行为不变；缺少对应 key_id 时解析返回可区分错误并阻断派发（不泄露密文细节）。备份产物 SHALL NOT 因此包含明文密钥值（表内只有密文与包裹后的 DEK）。

#### Scenario: 迁移保留 secret 行

- **WHEN** 将含 2 个 secret（共 3 个版本）与授予的 SQLite 库迁移到 PostgreSQL
- **THEN** 目标库三张表行数与内容哈希一致，使用同一 key ring 可正常解析

#### Scenario: 备份恢复后缺 key

- **WHEN** 恢复后的 Hub 未配置备份时使用的 KEK key id
- **THEN** 引用该 secret 的派发失败并返回可区分错误，不返回明文或密文片段

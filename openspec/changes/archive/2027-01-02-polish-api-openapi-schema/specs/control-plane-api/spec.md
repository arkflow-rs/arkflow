## ADDED Requirements

### Requirement: 错误信封完整性与 422 收编

Control Plane API SHALL 保证**全部错误响应为同构 JSON 信封**（含 `code`、人话 `message`、body 内 `correlation_id`）：

- **422 收编**：axum extractor 拒绝产生的 422 SHALL 由 correlation_middleware 统一包入标准 `ApiError` JSON 信封（`code=invalid_request`，serde 定位信息保留进 message；body 内 `correlation_id` 与 header 同值）——SHALL NOT 再出现 text/plain 裸 422（修体检 P1-4）；
- **code 名实相符**：body 反序列化错误的 code SHALL 为 `invalid_request`（原 `invalid_query` 名实不符纠偏）；
- **资源缺失语义**：`POST /api/v1/configuration/rollback/{version}` 对不存在版本 SHALL 返回 `404 configuration_version_not_found`（仅真正执行失败走 422/500，修体检 P1-5）——与 streams 族 `404 stream_not_found` 语义同构；
- **文案净化**：全部 API 错误 message SHALL 剥离内部错误链前缀（`Configuration error: ` / `IO error: ` 等枚举 Display 前缀与 os error 细节），SHALL NOT 向 API 消费者外泄内部错误结构（修体检 P2-5）；
- **别名完备**：`/config` 短别名族 SHALL 含 `/config/diff`（对齐 `/configuration/diff`，修体检 P2-4）。

#### Scenario: 422 收编为标准信封

- **WHEN** 对 `/api/v1/jobs` 提交合法 JSON 但缺 `spec` 字段
- **THEN** 返回 422 JSON 信封（code=invalid_request、message 含字段定位、body 内 correlation_id 与 header 同值），SHALL NOT 为 text/plain 裸响应

#### Scenario: rollback 版本缺失 404

- **WHEN** `POST /api/v1/configuration/rollback/9999`（版本不存在）
- **THEN** 返回 404 `configuration_version_not_found`，message 零内部枚举前缀与 os error 细节；版本存在但执行失败才返回 422/500

#### Scenario: diff 短别名

- **WHEN** 请求 `/api/v1/config/diff`
- **THEN** 与 `/api/v1/configuration/diff` 行为一致

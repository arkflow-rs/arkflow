## MODIFIED Requirements

### Requirement: 内核错误变体契约 SHALL 成文且连接器分类 SHALL 基于结构判定

`Error` 变体的内核语义 SHALL 在 spec 与 `arkflow-core` 的变体文档注释中成文:source 读路径 `EOF`=有界源自然耗尽(优雅结束)、`Disconnection`=已建立会话的接收失败且重连有帮助(内核唯一触发重连的变体)、`Connection`=建连期或状态永久错误(致命)、其余变体=致命;sink 写路径任何错误在内核默认均为致命(组件内有界自重连是组件行为而非内核语义),仅当该 output 显式声明 `on_error: dlq` 或 `drop` 时内核才按变体对 sink 错误做有界重试或路由(见 `structured-dlq`);`InputChannelClosed` 专用于 interior chain 通道关闭,连接器 MUST NOT 将通道关闭重新包装为 `Process` 字符串。连接器内的暂态/永久错误分类器 MUST 基于结构化判定(错误类别、错误码、精确短语白名单)而非过宽子串;分类不确定时 MUST 倾向暂态归类(`Disconnection`,内核有退避重连可恢复)而非永久归类(致命,Job 死亡)。

#### Scenario: 子源重连期间通道关闭

- **WHEN** `multiple_inputs` 的某个子源进入重连流程且其内部通道在此期间关闭
- **THEN** 该条件映射为 `Error::InputChannelClosed`
- **THEN** 内核按既有 interior-chain 语义处理,而不是作为 `Process` 致命失败终止 Job

#### Scenario: Redis 认证错误判永久

- **WHEN** Redis input 遇到认证/权限/命令不存在的结构化错误类别
- **THEN** 分类为永久错误(致命)
- **THEN** 消息含 "invalid" 一词但错误类别为暂态(IO/超时/断连)时,MUST 分类为暂态而非永久

#### Scenario: Redis 暂态错误判可重连

- **WHEN** Redis input 遇到 IO/超时/连接中断类错误
- **THEN** 分类为暂态,`read()` 返回 `Error::Disconnection`,内核按退避重连

#### Scenario: 变体文档注释承载语义

- **WHEN** 开发者查看 `arkflow-core` 的 `Error::EOF`/`Error::Disconnection` 定义
- **THEN** doc comment 说明各自的三分法语义与合法使用位置,并与 spec 一致

#### Scenario: 未声明策略时 sink 错误仍然致命

- **WHEN** output 未声明 `on_error`(或声明 `fail`)且 `write_batch` 返回任一变体的错误
- **THEN** 内核不对该错误做任何重试或路由,按既有致命语义失败

### Requirement: output 连接器的错误变体 SHALL 按暂态/确定性/建连三分类纪律映射

output 写路径的变体选择在默认策略下是文档级语义(内核对 sink 错误一律致命),在显式 `on_error` 策略下是内核判定重试、路由或致命的依据,因此 MUST 遵守:`Disconnection`=暂态传输失败(换新连接重试可能成功);`Process`=确定性失败(SQL 语法、约束违反、编码错误);`Connection`=运行期建连失败(服务不可达、认证拒绝);`EOF` MUST NOT 出现在 output;运行期建连失败 MUST NOT 映射为 `Config`(`Config` 保留给构建期的非法配置)。在显式 `on_error` 策略下,`Connection` MUST 被内核视为可重试但绝不进入 DLQ(建连失败多为环境或凭据问题,重试耗尽后按致命处理),详见 `structured-dlq`。output 侧与 source 建连期的"未连接"guard MUST 映射为带消息的 `Connection`;source 接收路径的会话丢失 guard MUST 保持 `Disconnection`(内核重连是恢复路径)。具备组件内有界自重连的 output(mqtt)按其既有需求执行,不强制本分类。

#### Scenario: SQL output 事务中途断连

- **WHEN** SQL output 在 begin/insert/commit 期间遭遇数据库连接断开或服务不可用(暂态)
- **THEN** 错误映射为 `Error::Disconnection`,错误消息可区分于确定性失败

#### Scenario: SQL output 确定性失败保持 Process

- **WHEN** SQL output 遭遇 SQL 语法错误、约束违反或标识符错误
- **THEN** 错误映射为 `Error::Process`(重试无帮助)

#### Scenario: SQL output 运行期建连失败

- **WHEN** SQL output 在写路径惰性建连时目标数据库不可达
- **THEN** 错误映射为 `Error::Connection` 而非 `Config`
- **WHEN** 配置中的连接串本身非法(构建期)
- **THEN** 保持 `Error::Config`

#### Scenario: pgvector output 与 SQL output 同纪律

- **WHEN** pgvector output 遭遇暂态断连或确定性失败
- **THEN** 按 SQL output 同一分类纪律映射

#### Scenario: NATS/Redis output publish 暂态失败

- **WHEN** NATS/Redis output 的 publish 因传输层暂态失败
- **THEN** 错误映射为 `Error::Disconnection`,不再映射为 `Error::Process`

#### Scenario: 未连接 guard 按位置映射

- **WHEN** output 侧或 source 建连期的 guard 判定"未连接"状态
- **THEN** 映射为带消息的 `Error::Connection`
- **WHEN** source 接收路径的 guard 判定会话丢失
- **THEN** 保持 `Error::Disconnection`

#### Scenario: 显式 on_error 下变体决定内核处置

- **WHEN** 声明 `on_error: dlq` 的 output 先后返回 `Error::Process`、`Error::Disconnection`(持续)与 `Error::Connection`(持续)
- **THEN** 内核立即把 `Process` 对应的投递路由到 DLQ;对 `Disconnection` 重试耗尽后路由到 DLQ;对 `Connection` 重试耗尽后让算子失败,且不向 DLQ 写入任何记录

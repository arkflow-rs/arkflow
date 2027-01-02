/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by specific language governing permissions and
 *    limitations under the License.
 */

// Competitive comparison matrix (SPEC: S3 evaluator loop). Seven closed
// dimensions × four products, per docs/research/competitor-dimensions.md
// (口径 v1.0). Honesty rules encoded in the data model:
//   * every cell carries a `source` (URL + access date) or `unverified`,
//   * no second-hand reviews, no guesses — an unverifiable cell stays
//     unverified,
//   * ArkFlow's own cells cite the repo/docs; benchmark claims follow
//     benchmark-protocol.md (machine-specific measurements, no estimates).
// Neutral phrasing throughout: the matrix states differences, not rankings.

export interface Bilingual {
  en: string;
  zh: string;
}

export interface CellSource {
  /** Where the fact comes from — the page the claim was read on. */
  label: string;
  url: string;
  /** Access date (YYYY-MM-DD); facts drift, dates make it auditable. */
  date: string;
}

export interface ComparisonCell {
  /** Compact verdict shown in the grid cell. */
  chip: Bilingual;
  /** Detail shown in the panel when the cell is selected. */
  detail: Bilingual;
  /** Public source for the fact, or null when it could not be verified. */
  source: CellSource | null;
}

export interface ComparisonDimension {
  id: string;
  label: Bilingual;
  /** One line on what this dimension measures (from the 口径 doc). */
  note: Bilingual;
  cells: {
    arkflow: ComparisonCell;
    redpandaConnect: ComparisonCell;
    arroyo: ComparisonCell;
    risingwave: ComparisonCell;
  };
}

export const COMPARISON_ACCESS_DATE = '2026-12-13';

export const COMPARISON_VERSIONS: Record<string, string> = {
  arkflow: '0.8.0',
  redpandaConnect: '4.123.0',
  arroyo: 'docs as of 2026-12-13',
  risingwave: 'docs as of 2026-12-13',
};

const D = COMPARISON_ACCESS_DATE;

export const COMPARISON_DIMENSIONS: ComparisonDimension[] = [
  {
    id: 'deployment',
    label: {en: 'Deployment shape', zh: '部署形态'},
    note: {
      en: 'Binary/container/operator surface and edge constraints.',
      zh: '二进制/容器/算子形态与边缘约束。',
    },
    cells: {
      arkflow: {
        chip: {en: 'single binary', zh: '单二进制'},
        detail: {
          en: 'One static Rust binary (cargo build, no protobuf compiler needed); published container images for amd64 and arm64 (native arm64 build); Kubernetes via manifests/Helm; optional Hub–Agent control plane for fleets; engine-minimal cargo feature set for edge builds.',
          zh: '单个静态 Rust 二进制（cargo 构建，无需 protobuf 编译器）；发布 amd64 与 arm64 双架构容器镜像（arm64 原生构建）；Kubernetes 走清单/Helm；机群可选 Hub–Agent 控制面；engine-minimal cargo 特性集面向边缘裁剪。',
        },
        source: {
          label: 'ArkFlow install & docker docs',
          url: 'https://github.com/arkflow-rs/arkflow/blob/main/docs/docs/get-started/1-install.md',
          date: D,
        },
      },
      redpandaConnect: {
        chip: {en: 'single binary + operator', zh: '单二进制 + 算子'},
        detail: {
          en: 'Single Go binary; managed via the rpk CLI (rpk-managed install "doesn\'t include the connectors that need cgo"); Helm chart and a beta Kubernetes Operator (Operator requires an Enterprise license); prebuilt binary with cgo support for Linux AMD64.',
          zh: '单个 Go 二进制；rpk CLI 管理（rpk 方式"不含需要 cgo 的连接器"）；Helm chart 与 beta 阶段的 Kubernetes Operator（Operator 需 Enterprise 许可）；带 cgo 的预构建二进制仅 Linux AMD64。',
        },
        source: {
          label: 'Redpanda Connect install overview',
          url: 'https://docs.redpanda.com/connect/install/',
          date: D,
        },
      },
      arroyo: {
        chip: {en: 'single binary', zh: '单二进制'},
        detail: {
          en: '"Arroyo ships as a single binary, which can be easily installed locally or run in a container." Install paths: Homebrew, curl script, Docker, Helm for Kubernetes; Cloudflare sponsors a managed offering (Basin Pipelines).',
          zh: '官方原文："Arroyo ships as a single binary, which can be easily installed locally or run in a container." 安装路径：Homebrew、curl 脚本、Docker、Kubernetes Helm；Cloudflare 赞助托管版（Basin Pipelines）。',
        },
        source: {
          label: 'Arroyo docs home',
          url: 'https://www.arroyo.dev/docs/',
          date: D,
        },
      },
      risingwave: {
        chip: {en: 'standalone process / k8s', zh: 'standalone 进程 / k8s'},
        detail: {
          en: 'Standalone mode "starts the cluster as a single process" (serving/streaming/meta/compactor embedded, SQLite meta store, LocalFs object store); Docker Compose, a Kubernetes operator, and RisingWave Cloud for managed runs. Requires SIMD (AVX2 on x86_64, NEON on arm64).',
          zh: 'standalone 模式"以单进程启动整个集群"（serving/streaming/meta/compactor 全部内嵌，元数据用 SQLite，对象存储用 LocalFs）；另有 Docker Compose、Kubernetes operator 与托管版 RisingWave Cloud。需要 SIMD 指令（x86_64 需 AVX2，arm64 需 NEON）。',
        },
        source: {
          label: 'RisingWave standalone mode',
          url: 'https://docs.risingwave.com/operate/rw-standalone-mode',
          date: D,
        },
      },
    },
  },
  {
    id: 'onboarding',
    label: {en: 'Time to first real pipeline', zh: '首个真实管道的上手时间'},
    note: {
      en: 'Steps from zero to a non-hello-world pipeline, with blocking points.',
      zh: '从零到"非 hello-world 管道"的步骤数与阻塞点。',
    },
    cells: {
      arkflow: {
        chip: {en: '3 steps, offline', zh: '3 步，全程离线'},
        detail: {
          en: 'Save a YAML config → `--validate` (compiles through the real engine kernel) → run. No broker, database, or cluster required: the bundled generate input and stdout output make the first pipeline fully offline. A browser Playground runs the same validation via a wasm build.',
          zh: '存一份 YAML 配置 → `--validate`（穿过真引擎内核编译）→ 运行。不需要 broker、数据库或集群：内置 generate 输入与 stdout 输出让第一条管道完全离线可跑。浏览器 Playground 用 wasm 构建跑同一套校验。',
        },
        source: {
          label: 'ArkFlow quickstart',
          url: 'https://github.com/arkflow-rs/arkflow/blob/main/docs/docs/get-started/2-quickstart.md',
          date: D,
        },
      },
      redpandaConnect: {
        chip: {en: 'unverified', zh: '未验证'},
        detail: {
          en: 'Install methods verified (rpk / binary / Helm / Operator); a step-by-step quickstart walk-through was not performed for this matrix, so the step count and blocking points stay unverified rather than estimated.',
          zh: '已核实安装方式（rpk / 二进制 / Helm / Operator）；本矩阵未逐走其 quickstart，步骤数与阻塞点保持"未验证"而非估计。',
        },
        source: null,
      },
      arroyo: {
        chip: {en: 'unverified', zh: '未验证'},
        detail: {
          en: 'Pipelines are defined in SQL and a local web UI serves on port 5115 (per the Docker run command); the actual first-pipeline walk-through was not performed for this matrix.',
          zh: '管道用 SQL 定义，本地 Web UI 监听 5115 端口（来自其 docker run 命令）；本矩阵未实际走通首条管道。',
        },
        source: null,
      },
      risingwave: {
        chip: {en: 'unverified', zh: '未验证'},
        detail: {
          en: 'The hosted tutorials page advertises a ~5-minute single-node Docker install; a real (non-hello-world) first pipeline walk-through was not performed for this matrix.',
          zh: '托管教程页宣传单节点 Docker 安装约 5 分钟；本矩阵未实际走通"非 hello-world"的首条管道。',
        },
        source: null,
      },
    },
  },
  {
    id: 'sandbox',
    label: {en: 'Sandbox & embedding', zh: '沙盒与嵌入式'},
    note: {
      en: 'In-browser validation/execution, embeddable surface, offline config checks.',
      zh: '浏览器内校验/执行、嵌入式嵌入面、配置离线校验。',
    },
    cells: {
      arkflow: {
        chip: {en: 'wasm playground + SDK', zh: 'wasm Playground + SDK'},
        detail: {
          en: 'In-browser Playground runs a real wasm build of the engine (validate + DAG export, honest degradation when the chunk cannot load); config validates offline through the same kernel (`--validate`); a JSON Schema powers editor completion; an experimental Python SDK embeds the engine in-process.',
          zh: '浏览器 Playground 运行真 wasm 引擎构建（校验 + DAG 导出，chunk 无法加载时诚实降级）；配置经同一内核离线校验（`--validate`）；JSON Schema 支撑编辑器补全；实验性 Python SDK 把引擎嵌入进程内。',
        },
        source: {
          label: 'ArkFlow playground & SDK docs',
          url: 'https://github.com/arkflow-rs/arkflow/blob/main/docs/docs/get-started/python-sdk.md',
          date: D,
        },
      },
      redpandaConnect: {
        chip: {en: 'unverified', zh: '未验证'},
        detail: {
          en: 'No browser sandbox was found in the public docs checked for this matrix; a Go embedding API exists (the project is a Go library), but the sandbox/embedding surface was not verified cell-by-cell.',
          zh: '本次核查的公开文档中未发现浏览器沙盒；项目本身是 Go 库、存在嵌入式面，但未逐项核验。',
        },
        source: null,
      },
      arroyo: {
        chip: {en: 'local web UI', zh: '本地 Web UI'},
        detail: {
          en: 'A local web interface ships with the binary (the Docker docs map port 5115); no browser-native sandbox (execution outside the browser) was found in the pages checked. Rust library embedding exists at the code level but was not verified from docs.',
          zh: '二进制自带本地 Web 界面（Docker 文档映射 5115 端口）；本次核查的页面中未发现浏览器原生沙盒（浏览器内执行）。代码层面存在 Rust 库嵌入面，但未从文档核实。',
        },
        source: {
          label: 'Arroyo docs home (Docker command)',
          url: 'https://www.arroyo.dev/docs/',
          date: D,
        },
      },
      risingwave: {
        chip: {en: 'hosted playground', zh: '托管 Playground'},
        detail: {
          en: 'A hosted tutorial playground exists (tutorials.risingwave.com); it executes against RisingWave\'s hosted environment, not in your browser. No in-docs browser engine was found.',
          zh: '存在托管教程 Playground（tutorials.risingwave.com）；它对 RisingWave 的托管环境执行，不在你的浏览器里。未发现文档内嵌浏览器引擎。',
        },
        source: {
          label: 'RisingWave tutorials',
          url: 'https://tutorials.risingwave.com/docs/install',
          date: D,
        },
      },
    },
  },
  {
    id: 'connectors',
    label: {en: 'Connector breadth', zh: '连接器广度'},
    note: {
      en: 'Built-in source/sink counts, counted from component catalogs, not marketing pages.',
      zh: '内置 source/sink 数量，从组件清单数起，不数营销页。',
    },
    cells: {
      arkflow: {
        chip: {en: '54 components', zh: '54 个组件'},
        detail: {
          en: '54 registered components in the generated inventory: 14 inputs, 16 outputs, 15 processors, 4 buffers, 4 codecs, 1 temporary source. The inventory is machine-exported from the binary registry (`arkflow components list`), so the count is reproducible from any build.',
          zh: '生成的组件清单含 54 个注册组件：输入 14、输出 16、处理器 15、缓冲 4、编解码器 4、临时源 1。清单由二进制注册中心机器导出（`arkflow components list`），任何构建都能复现这个数。',
        },
        source: {
          label: 'ArkFlow component inventory (generated)',
          url: 'https://github.com/arkflow-rs/arkflow/blob/main/docs/reference/component-inventory.json',
          date: D,
        },
      },
      redpandaConnect: {
        chip: {en: 'catalog, count unverified', zh: '有清单，数目未验证'},
        detail: {
          en: 'A searchable component catalog exists (inputs/outputs/processors/buffers/scanners, Certified vs Community tiers, per-component Cloud/Enterprise flags); the docs checked do not state a total count, and the catalog page was too large to count reliably in this pass — the number stays unverified rather than approximated.',
          zh: '存在可检索的组件目录（input/output/processor/buffer/scanner，分 Certified 与 Community 两级，逐组件标注 Cloud/Enterprise 可用性）；本次核查的文档未给出总数，目录页体量过大无法可靠清点——数目保持"未验证"而不做近似。',
        },
        source: {
          label: 'Redpanda Connect components catalog',
          url: 'https://docs.redpanda.com/redpanda-connect/about',
          date: D,
        },
      },
      arroyo: {
        chip: {en: '20 connectors', zh: '20 个连接器'},
        detail: {
          en: 'The connectors page documents 20 connectors (the page itself notes "the list of connectors is constantly expanding"): 16 sources, 14 sinks (10 dual), 1 lookup (Redis). Sample surface: Kafka/Redpanda, Kinesis, MQTT, NATS, Postgres/MySQL CDC, Iceberg, filesystem, webhook.',
          zh: '连接器页记录 20 个连接器（页面自述"清单持续扩充"）：源 16、汇 14（其中 10 个双向）、lookup 1（Redis）。覆盖面举例：Kafka/Redpanda、Kinesis、MQTT、NATS、Postgres/MySQL CDC、Iceberg、文件系统、webhook。',
        },
        source: {
          label: 'Arroyo connectors',
          url: 'https://www.arroyo.dev/docs/connectors',
          date: D,
        },
      },
      risingwave: {
        chip: {en: 'unverified', zh: '未验证'},
        detail: {
          en: 'Source/sink catalogs exist in the docs; a reliable total count was not extracted in this pass (the integrations index was not enumerable), so the count stays unverified.',
          zh: '文档中存在 source/sink 目录；本轮未能可靠清点总数（集成索引不可枚举），数目保持"未验证"。',
        },
        source: null,
      },
    },
  },
  {
    id: 'delivery',
    label: {en: 'Backpressure & fault tolerance', zh: '背压与容错语义'},
    note: {
      en: 'Backpressure propagation, at-least-once / exactly-once, checkpoints/WAL, DLQ.',
      zh: '背压传导、至少一次/精确一次、检查点/WAL、DLQ。',
    },
    cells: {
      arkflow: {
        chip: {en: 'bounded channels + WAL', zh: '有界通道 + WAL'},
        detail: {
          en: 'Bounded channels (capacity 1024) between every stage — producers block, memory stays bounded; output writes strictly in input order. At-least-once by default; exactly-once reachable via transactional Kafka outputs (with in-transaction source-offset commits); WAL for crash-safe ingestion of non-replayable sources; barrier checkpoints for job state; structured DLQ with payload truncation and a consecutive-error circuit breaker.',
          zh: '每级之间是有界通道（容量 1024）——生产端阻塞、内存有界；输出严格按输入顺序写。默认至少一次；经事务型 Kafka 输出可达精确一次（源位点在事务内提交）；WAL 让不可重放源的接入抗崩溃；作业状态走屏障检查点；结构化 DLQ 带载荷截断与连续错误熔断器。',
        },
        source: {
          label: 'ArkFlow delivery semantics & DLQ docs',
          url: 'https://github.com/arkflow-rs/arkflow/blob/main/docs/docs/build/delivery-semantics.md',
          date: D,
        },
      },
      redpandaConnect: {
        chip: {en: 'at-least-once, in-process', zh: '至少一次，进程内事务'},
        detail: {
          en: '"When connecting to at-least-once inputs and outputs, Redpanda Connect guarantees at-least-once delivery" via a transactional batch-ack model with "no need for disk-based checkpointing". Duplicates may occur on recovery; external state may break the guarantee; exactly-once is not offered as a pipeline-level guarantee.',
          zh: '官方原文："When connecting to at-least-once inputs and outputs, Redpanda Connect guarantees at-least-once delivery"，基于事务性批次确认模型，"无需基于磁盘的检查点"。恢复期可能出现重复；外部状态可能破坏该保证；不提供管道级精确一次保证。',
        },
        source: {
          label: 'Redpanda Connect delivery semantics guide',
          url: 'https://docs.redpanda.com/connect/guides/delivery_semantics',
          date: D,
        },
      },
      arroyo: {
        chip: {en: 'checkpoints; EOS unverified', zh: '有检查点；EOS 未验证'},
        detail: {
          en: '"State checkpointing for fault-tolerance and pipeline recovery" plus event-time processing with watermarks, per the docs home. An explicit exactly-once claim was not found in the pages checked for this matrix, so it stays unverified.',
          zh: '文档主页写明"State checkpointing for fault-tolerance and pipeline recovery"，以及带水位线的事件时间处理。本轮核查页面中未找到显式的精确一次声明，保持"未验证"。',
        },
        source: {
          label: 'Arroyo docs home',
          url: 'https://www.arroyo.dev/docs/',
          date: D,
        },
      },
      risingwave: {
        chip: {en: 'state in object storage', zh: '状态存对象存储'},
        detail: {
          en: 'Streaming-database architecture: internal state, tables, and materialized views live in object storage (S3-compatible), which the docs credit for "failure recovery in seconds"; exactly-once appears in the docs only for the lakehouse use case ("Continuous, exactly-once ingestion into open-format tables"). Checkpoint mechanics were not detailed in the pages checked.',
          zh: '流数据库架构：内部状态、表与物化视图都在对象存储（S3 兼容）中，文档称由此实现"秒级故障恢复"；精确一次仅在 lakehouse 用例中出现（"Continuous, exactly-once ingestion into open-format tables"）。本轮核查页面未展开检查点机制细节。',
        },
        source: {
          label: 'RisingWave docs home',
          url: 'https://docs.risingwave.com/',
          date: D,
        },
      },
    },
  },
  {
    id: 'license',
    label: {en: 'License', zh: '许可证'},
    note: {
      en: 'License type and commercial restrictions, from each repository.',
      zh: '许可证类型与商用限制，取自各家仓库。',
    },
    cells: {
      arkflow: {
        chip: {en: 'Apache-2.0', zh: 'Apache-2.0'},
        detail: {
          en: 'Apache-2.0 for the whole repository.',
          zh: '整个仓库均为 Apache-2.0。',
        },
        source: {
          label: 'ArkFlow LICENSE',
          url: 'https://github.com/arkflow-rs/arkflow/blob/main/LICENSE',
          date: D,
        },
      },
      redpandaConnect: {
        chip: {en: 'Apache-2.0 + RCL', zh: 'Apache-2.0 + RCL'},
        detail: {
          en: 'Two licenses: "Apache-2.0 covers the majority of connectors and functionality, and RCL (Redpanda Community License) which covers enterprise features" (repo licenses/README). The Kubernetes Operator additionally requires an Enterprise license per the install docs.',
          zh: '双许可："Apache-2.0 覆盖绝大多数连接器与功能，RCL（Redpanda Community License）覆盖企业特性"（仓库 licenses/README）。按安装文档，Kubernetes Operator 另需 Enterprise 许可。',
        },
        source: {
          label: 'Redpanda Connect licenses/README.md',
          url: 'https://github.com/redpanda-data/connect/tree/main/licenses',
          date: D,
        },
      },
      arroyo: {
        chip: {en: 'Apache-2.0', zh: 'Apache-2.0'},
        detail: {
          en: '"Arroyo is fully open-source under the Apache 2.0 license" (docs); the repository carries Apache-2.0.',
          zh: '"Arroyo is fully open-source under the Apache 2.0 license"（官方文档）；仓库为 Apache-2.0。',
        },
        source: {
          label: 'Arroyo repository license',
          url: 'https://github.com/arroyosystems/arroyo',
          date: D,
        },
      },
      risingwave: {
        chip: {en: 'Apache-2.0', zh: 'Apache-2.0'},
        detail: {
          en: 'The repository carries Apache-2.0 (GitHub license detection).',
          zh: '仓库为 Apache-2.0（GitHub 许可检测）。',
        },
        source: {
          label: 'RisingWave repository license',
          url: 'https://github.com/risingwavelabs/risingwave',
          date: D,
        },
      },
    },
  },
  {
    id: 'benchmark',
    label: {en: 'Benchmark reproducibility', zh: 'Benchmark 可复验性'},
    note: {
      en: 'Is there a public, reproducible benchmark (protocol + commands + environment), or only marketing numbers?',
      zh: '是否存在公开可复现基准（协议+命令+环境），还是只有营销数字？',
    },
    cells: {
      arkflow: {
        chip: {en: 'public reproducible suite', zh: '公开可复现套件'},
        detail: {
          en: 'A self-contained benchmark suite ships in the repository (`cargo run -p arkflow --release --example benchmark`), runs offline, emits markdown + JSON reports, and executes in CI on every main merge with the JSON artifact retained 90 days. The 2027-01-02 v0.7.0 archive reports measurements from one Apple M1 Pro laptop on macOS, not a cross-product comparison.',
          zh: '仓库自带自包含基准套件（`cargo run -p arkflow --release --example benchmark`），离线可跑，输出 markdown + JSON 报告，并在 CI 每次 main 合并时执行（JSON 产物保留 90 天）。2027-01-02 的 v0.7.0 归档披露的是一台 Apple M1 Pro 笔记本在 macOS 上的实测基线，不用于跨产品比较。',
        },
        source: {
          label: 'ArkFlow v0.7.0 benchmark archive',
          url: 'https://github.com/arkflow-rs/arkflow/blob/main/docs/research/benchmark-2027-01-02.md',
          date: '2027-01-02',
        },
      },
      redpandaConnect: {
        chip: {en: 'no public protocol found', zh: '未发现公开口径'},
        detail: {
          en: 'No public, reproducible benchmark protocol (scenario matrix + commands + environment annotations) was found in the docs checked for this matrix.',
          zh: '本轮核查的文档中未发现公开、可复现的基准口径（场景矩阵 + 命令 + 环境标注）。',
        },
        source: null,
      },
      arroyo: {
        chip: {en: 'unverified', zh: '未验证'},
        detail: {
          en: 'A Nexmark benchmark connector exists (suggesting benchmark work), but a public reproducible protocol with commands and environment annotations was not verified in this pass.',
          zh: '存在 Nexmark 基准连接器（暗示有基准工作），但本轮未核实到含命令与环境标注的公开可复现口径。',
        },
        source: null,
      },
      risingwave: {
        chip: {en: 'unverified', zh: '未验证'},
        detail: {
          en: 'Marketing pages reference performance comparisons, but a public reproducible protocol (commands + environment) was not verified in this pass — per the honesty rules this is recorded as unverified, not as an absence.',
          zh: '营销页有性能对比的表述，但本轮未核实到公开可复现口径（命令 + 环境）——按诚实红线记为"未验证"，不推断为"不存在"。',
        },
        source: null,
      },
    },
  },
];

---
description: 以 Docker 容器方式运行 ArkFlow。
---

# Docker

仓库自带多阶段 [`docker/Dockerfile`](https://github.com/arkflow-rs/arkflow/blob/main/docker/Dockerfile):
用 `cargo-chef` 分层缓存构建 release 二进制，运行于 `debian:bookworm-slim` 之上。带 release 标签的构建由 CI 发布为容器镜像；下文介绍引擎的运行、状态持久化与自行构建镜像。

## 选镜像标签

固定实际发布的镜像标签（例如 `v0.6.0`，不要省略 `v`）或摘要，不要在生产环境使用会变化的 `:latest`。
`v0.6.0` 镜像只有 Linux amd64。ARM64 机器可以在支持模拟的 Docker 环境中运行以下命令，或者[从源码构建原生镜像](#自行构建镜像)。

## 运行引擎

镜像默认命令为 `/app/arkflow --config /app/etc/config.yaml`，因此把配置挂载到该路径即可满足单节点部署的全部需要：

```bash
docker run --platform linux/amd64 -d --name arkflow \
  -v "$PWD/config.yaml:/app/etc/config.yaml:ro" \
  -v arkflow-data:/app/data \
  ghcr.io/arkflow-rs/arkflow:v0.6.0   # 固定使用已发布的 tag(或 digest);生产环境不要浮动 :latest
```

- **`-v arkflow-data:/app/data`** 只持久化 `/app/data` 下的文件。把本地 WAL、嵌入式状态及本地 checkpoint 存储指向这个卷；写到其他目录的文件不会保留。

默认情况下，容器内的探针只监听自己的 `127.0.0.1:8080`，只加 Docker 端口映射不能使它可达。主机需要访问探针时，在挂载的私有配置中设置如下字段。把占位值替换为高强度随机令牌，不要提交到源码：

```yaml validate=fragment wrap=engine
health_check:
  enabled: true
  address: "0.0.0.0:8080"
  api_token: "<replace-with-a-random-token>"
```

使用 `-p 127.0.0.1:8080:8080` 在 Docker 主机的回环地址发布，然后运行 `curl -fsS http://127.0.0.1:8080/readiness`。健康端点与控制 API 共用监听地址，请保留令牌，不要将此端口直接发布到公网。

### 分布式作业

请使用相互兼容的引擎与 Hub/Agent。`v0.6.0` 支持基础 split 放置；持久化 split Job 的协调恢复仅在 Next 支持。请固定镜像摘要或源码提交。

参与 `split` 放置的节点必须发布可路由的数据面：设置 `health_check.data_port` 与 `health_check.data_host`（对端拨号的局域网地址，而不是 `0.0.0.0`），并用 `-p <data_port>:<data_port>` 发布端口。未设置 `data_port` 的节点保持共置放置行为，也不宣告 `network_shuffle` 能力——参见[分布式 Job](/zh-Hans/docs/build/distributed-jobs)。

## 容器化之前先校验

镜像携带完整二进制，错误配置可以在进入编排之前被发现：

```bash
docker run --rm --platform linux/amd64 \
  -v "$PWD/config.yaml:/app/etc/config.yaml:ro" \
  ghcr.io/arkflow-rs/arkflow:v0.6.0 \
  /app/arkflow --config /app/etc/config.yaml --validate
```

配置校验不能证明进程运行时能监听端口、写入挂载目录、访问消息代理或完成输出。部署前还要在容器内运行并验证实际输入与输出。

## 自行构建镜像

Dockerfile 需要完整的工具链头（clang、protobuf-compiler、OpenSSL、libcurl，以及 Python UDF 处理器所需的 python3-dev）;`cargo-chef` 的 planner/builder 拆分把依赖重编译排除在每次变更的路径之外：

```bash
git clone --branch v0.6.0 --depth 1 https://github.com/arkflow-rs/arkflow.git
cd arkflow
docker build -f docker/Dockerfile -t arkflow:local .
```

:::note
release profile 使用 fat LTO；构建需要充足的磁盘与内存（BuildKit 缓存加上链接期优化）。CI 在构建前清理本地镜像缓存并添加 swap，也是出于同样的原因。
:::

## 三个 Docker 事故与修复

**一、容器重启之后管道从零开始。**
默认相对路径写入的一切都在 `/app` 之下——WAL 目录、内嵌状态、检查点存储。没有卷，重建的容器全部归零。挂一个卷，把持久路径都指进去：

```diff
 docker run --platform linux/amd64 -d --name arkflow \
    -v "$PWD/config.yaml:/app/etc/config.yaml:ro" \
-  ghcr.io/arkflow-rs/arkflow:v0.6.0
+  -v arkflow-data:/app/data \
+  ghcr.io/arkflow-rs/arkflow:v0.6.0
```

**二、split 放置节点从不宣告 `network_shuffle`。**
数据面需要可路由的端口：`health_check.data_port` + `health_check.data_host`（对端拨号的局域网地址，不是 `0.0.0.0`）和 `-p <data_port>:<data_port>`。缺了它们节点保持 colocated 放置——安静，但对 split 作业没用（见[分布式作业](/zh-Hans/docs/build/distributed-jobs)）。

**三、宿主机上 `--validate` 通过，容器里启动就失败。**
容器把配置以只读方式挂载在 `/app/etc/config.yaml`——带相对路径（`./data/wal`）的配置解析的是容器内的路径，不是你测试时用的宿主机目录。在**镜像里**校验（具体命令见下文"容器化之前先校验"），持久路径放在挂载的卷里。

## 控制面与控制台

Hub 及其控制台与引擎容器分别发布——它们的部署模型（二进制启动参数、SQLite/PostgreSQL 存储、静态控制台资产）见[控制面部署](/zh-Hans/docs/operate/control-plane/deploy)。

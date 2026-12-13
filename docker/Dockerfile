# syntax=docker/dockerfile:1.7

# ---- chef: 提供 cargo-chef 工具 ----
FROM rust:1.97-slim AS chef
RUN cargo install cargo-chef --locked
WORKDIR /app

# ---- planner: 仅生成依赖 recipe（不编译） ----
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# ---- builder: 先装系统依赖 → 预编译依赖 → 再编译项目 ----
FROM chef AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
    clang perl libfindbin-libs-perl make cmake gcc libssl-dev pkg-config \
    build-essential libsqlite3-dev protobuf-compiler python3 python3-dev \
    libcurl4-openssl-dev \
 && rm -rf /var/lib/apt/lists/*

# 关键：依赖层只依赖 recipe.json，业务代码改动不会让它失效
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json

# 现在才 COPY 真实源码，只触发业务代码编译
COPY . .
# aarch64 的 fat-LTO 链接峰值超过 ~39Gi（15Gi RAM + 24G swap 仍把 rustc
# OOM 杀掉，见 #1457），amd64 在 ~25Gi 内可过——arm64 降为 thin LTO，
# amd64 保持 workspace 的 fat-LTO profile 不变。
RUN if [ "$(uname -m)" = "aarch64" ]; then export CARGO_PROFILE_RELEASE_LTO=thin; fi \
 && cargo build --release

# ---- runtime ----
# debian:trixie-slim matches the builder's distro (rust:1.97-slim is
# trixie-based): the engine links `libpython3.13.so.1.0` (PyO3/UDF), which
# trixie's python3 provides. The previous bookworm runtime shipped
# python3.11, so every published image failed at startup with
# "libpython3.13.so.1.0: cannot open shared object file" — the image
# installed the right package name against the wrong distro.
FROM debian:trixie-slim AS arkflow

WORKDIR /app

# Install runtime dependencies. ca-certificates is required: the debian
# slim image ships no CA bundle, so without it every engine-side TLS
# connection (Kafka SASL_SSL, https outputs, schema registry) fails
# certificate verification (the server image already carries it).
RUN apt-get update && apt-get install -y --no-install-recommends \
    libsqlite3-0 python3 python3-dev ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Copy compiled binary from builder stage
COPY --from=builder /app/target/release/arkflow /app/arkflow

# Set environment variables
ENV RUST_LOG=info

# Set startup command
CMD ["/app/arkflow", "--config", "/app/etc/config.yaml"]

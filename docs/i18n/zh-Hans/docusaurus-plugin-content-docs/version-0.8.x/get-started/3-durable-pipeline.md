---
title: 持久化管道
sidebar_position: 3
description: 用一条带唯一标识的记录验证本地 WAL 在进程崩溃后的重放。
---

<TrackMark track="quickstart" />

# 教程：验证持久化管道

在[快速上手](./2-quickstart.md)中，数据在内存里流转。这次验证一个具体的故障点：**HTTP 输出已收到请求，但引擎还没等到响应，此时引擎进程突然退出。** 重启时不给新输入；如果仍送出同一个唯一 ID，就能区分 WAL 重放与重新生成样本。

## 1. 运行本地演练

需要原生 [ArkFlow CLI](./1-install.md) 和 Python 3（只用标准库）。下载并查看 [`verify_local_wal_replay.py`](https://github.com/arkflow-rs/arkflow/blob/main/examples/verify_local_wal_replay.py)，用它运行演练：

```bash
arkflow --version &&
  python3 verify_local_wal_replay.py "$(command -v arkflow)"
```

如果已经在当前源码仓库根目录，脚本路径为 `examples/verify_local_wal_replay.py`。该脚本可用 `v0.6.0` 引擎运行，不必重新构建 Next。它使用独立的临时目录和本机随机可用端口，仅强制终止自己启动的演练进程，不会接触你的运行实例、真实数据或 WAL。

应看到两行结果：第一次，接收端收到 `before-crash-…`，但没回 HTTP 成功；第二次，内存输入为空，重启仍发送**相同的 ID**，接收端返回 HTTP 204。脚本还会检查引擎日志中的 `WAL recovery: replaying entries`，任一检查失败都以非零状态退出。

## 2. 理解这次验证

流上的关键配置是：

```yaml validate=fragment wrap=durability
durability:
  enabled: true
  path: "./wal"
  sync: "per_entry"
```

`per_entry` 在记录交给管道前逐条同步到本地 WAL。崩溃前接收端看到了请求，但引擎未取得输出确认；重启因此会重放未确认的记录。两次都看到同一记录是本次实验的预期观察，不是精确一次投递。

## 3. 带到实际部署前

- 给接收端传稳定的事件 ID，按 ID 去重或做幂等更新；不要把收到 HTTP 请求或返回成功直接当成业务侧的持久提交。
- 把 WAL 放在持久卷上。演练验证的是**进程崩溃、原磁盘仍在**，不验证主机或磁盘丢失、断电、故障转移、消费代理的重投递，也不验证保存算子状态的 checkpoint。
- 评估延迟和吞吐需求，再选 `per_entry` 或 `group_commit`。后者合并同步，不等于每条立即落盘。

## 接下来去哪里

- [投递语义](/zh-Hans/docs/build/delivery-semantics) —— 了解重放、下游确认与重复投递的关系。
- [WAL 优化](/zh-Hans/docs/build/wal) —— `sync` 模式如何在延迟与吞吐之间取舍。
- [案例：持久化 webhook 采集](/zh-Hans/docs/build/recipes/case-webhook-durable) —— 同样的模式，搭配真实的 HTTP 源与 Kafka 输出。

---
slug: components
title: 组件
description: ArkFlow 流中可用的输入、输出、处理器、缓冲、编解码器与临时存储组件。
sidebar_position: 5
---

# 组件

ArkFlow 内置六类共 53 个注册组件。本节的每个页面都会与实时组件注册表进行机器校验:这里的类型名称、配置 schema 与示例不会与二进制悄然漂移。

<ComponentExplorer />

## 从 CLI 发现组件

也可以直接通过二进制查询注册表——参见 [CLI 参考](/zh-Hans/docs/reference/cli):

```bash
arkflow components list             # 所有组件,按类型分组
arkflow components list --kind codec --format json
arkflow components show input kafka # 查看单个组件的 schema + 示例
```

自动生成的[组件清单](/zh-Hans/docs/reference/component-inventory)是同一份数据的表格呈现。

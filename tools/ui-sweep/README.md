# tools/ui-sweep — 文档站 UI 破相拉网门禁

`sweep.mjs` 是文档站全站 UI 几何破相扫描器（P0 门禁）的仓库内正身。检测原理、
产物格式与放行标准的完整说明见 PR #1466（首轮拉网）与 #1475（复验轮）；
本目录保证门禁可复现——运行副本若带本地补丁，以这里为准回同步。

## 运行

```sh
# 1. 生产构建并起服务（双语 build 产出 docs/build）
cd docs && pnpm build
pnpm exec docusaurus serve --port 4173 --dir build &

# 2. 全矩阵扫描（en/zh × light/dark × 1440/1024/390，~45 个页面）
node tools/ui-sweep/sweep.mjs --matrix full --base http://127.0.0.1:4173
```

依赖：Node ≥ 18 与 `playwright-core`（`npm i --prefix <dir> playwright-core`，
或用既有运行环境的 node_modules）。`--serve` 可让脚本自行起服务，此时用
`SWEEP_DOCS_DIR` 指定 docs 目录（默认硬编码的历史工作区路径）。

## 放行标准

**exit 0 = findings 中无 P0/P1 条目**。P2（zh 裸英文、暗色边框消失）为记录项，
不阻断。 findings/runs 默认写入 sweep 输出目录，`FINDINGS_FILE`/`RUNS_FILE`/
`SWEEP_VPS`/`SWEEP_DOCS_DIR` 环境变量可定向。

## data-af-decorative 站点契约

页面可用 `data-af-decorative` 标记**刻意出血的装饰画区域**（当前仅首页 hero
artwork 与页脚 wave，见 `docs/src/components/home/Home.tsx`、
`FlowArtwork.tsx`）。豁免口径（#1475 复验报告 §5 处方收紧后）：

1. 前置护栏：页面无横向滚动（`scrollWidth ≤ innerWidth + 1`）才可能豁免；
   真实滚动溢出由 `page-hoverflow` 全额抓。
2. svg 内部绘图节点（`ownerSVGElement != null`）——被自身 svg 视口裁剪。
3. 带 `data-af-decorative` 标记的区域（`closest('[data-af-decorative]')`）。

**不豁免**：裸媒体标签（img/svg/canvas…）与"无文本含媒体容器"——部分可见的
骑跨内容图（mermaid、正文插图）会在自身元素上照常计 P1。

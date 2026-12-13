## ADDED Requirements

### Requirement: Console 生产代理 SSE 修补与构建冒烟

Console 生产形态的 Nginx 反向代理 SHALL 对 Server-Sent Events 端点 `/api/v1/events/stream` 配置四项（写入 `console/nginx.default.conf.template`）：`proxy_buffering off;`、`proxy_http_version 1.1;`、`proxy_set_header Connection "";`、`proxy_read_timeout <长超时>`——生产代理下 SSE SHALL 实时推送（SHALL NOT 被缓冲延迟成批量到达）。验收 SHALL 含 `vite build` 生产构建冒烟（生产构建产物在 Nginx 代理形态下全页可用）。

#### Scenario: 生产代理 SSE 实时

- **WHEN** 生产 Nginx 形态下打开 Console 订阅事件流
- **THEN** 事件实时逐条到达（SHALL NOT 缓冲攒批），重连后恢复订阅

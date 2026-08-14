# astrbot_plugin_necore_ws

把 necore 后端 `/necore/bots/ws/updates` 的 WebSocket 更新消息转发到订阅的 AstrBot 会话，主要面向 QQ / OneBot v11（AstrBot 中的 `aiocqhttp` 适配器）。目的：让社团成员在群里就能获知社团官网的最新动态（新文章、服务器动态）。

## 功能

- 支持同时连接多个 necore WebSocket，每个连接独立配置 `name`、`url`、`token`、`identifier`、心跳间隔。
- 定时向后端发送心跳 `{"type":"heartbeat", ...}`；后端也会周期性发送 `{"event":"ping"}` 保活，配合反向代理超时设置（如 Nginx `proxy_read_timeout`）避免连接被断开。
- 断线重连采用指数退避 + 随机抖动（默认 5s → 上限 120s），避免重连风暴。
- 推送内容：
  - `article_updated`：新文章标题、分类、简介与官网链接（`/news/detail/{id}`）。
  - `server_updated`：新服务器上线 / 下线 / 信息更新，附服务器列表链接（`/list`）。
- 未知事件默认不打扰群聊（可配置调试输出）。
- 支持当前群聊/私聊订阅开关，订阅状态持久化到 AstrBot data 目录。
- 群内命令只输出必要摘要，完整连接状态写入 AstrBot 控制台日志。

## 安装

将本目录放入：

```text
AstrBot/data/plugins/astrbot_plugin_necore_ws
```

或将 zip 包上传到 AstrBot WebUI 的插件安装页面。

## 配置

在 AstrBot WebUI 插件配置中修改 `websockets_json`，示例：

```json
[
  {
    "name": "main",
    "url": "wss://nmo.net.cn/necore/bots/ws/updates",
    "token": "bot_xxx",
    "identifier": "astrbot-main",
    "enabled": true,
    "append_identifier": true,
    "heartbeat_interval_seconds": 30
  }
]
```

说明：

- `url` 可以写 `ws://` / `wss://`，也可以写 `http://` / `https://`，插件会自动转换为 WebSocket 协议。
- 默认 `append_identifier=true`，最终连接地址为：

```text
wss://nmo.net.cn/necore/bots/ws/updates/astrbot-main
```

- 自定义地址可写：

```json
{
  "url": "wss://example.com/necore/bots/ws/updates/{identifier}",
  "append_identifier": false
}
```

其他配置项：

| 配置 | 默认 | 说明 |
|---|---|---|
| `connect_on_start` | `true` | 插件加载后自动连接 |
| `heartbeat_interval_seconds` | `30` | 客户端心跳间隔（单连接可覆盖） |
| `reconnect_interval_seconds` | `5` | 断线重连初始间隔（指数退避基数） |
| `reconnect_max_interval_seconds` | `120` | 重连间隔上限 |
| `notify_connection_changes` | `false` | 连接成功/断开时推送提示（同一来源 60s 内最多一条，防抖动刷屏） |
| `website_base_url` | `https://nmo.net.cn` | 推送消息中的跳转链接前缀 |
| `include_raw_json_for_unknown_events` | `false` | 调试：未知事件附带原始 JSON |
| `subscription_store_path` | 留空 | 订阅持久化文件路径，默认 AstrBot data/plugin_data/... |

## 指令

所有指令默认需要 AstrBot 管理员权限。

```text
/necorebot help
/necorebot sub on [来源|all]    订阅当前会话
/necorebot sub off [来源|all]   取消订阅
/necorebot sub status           查看订阅
/necorebot subscribers          查看所有订阅会话
/necorebot status               连接状态（详细日志在控制台）
/necorebot connect <来源|all>
/necorebot disconnect <来源|all>
/necorebot reload
/necorebot store
```

别名：`/nbot status`。

## 后端要求（necore ≥ 合并 department 分支后的版本）

- 路由：`GET /necore/bots/ws/updates/:identifier`。
- 鉴权：`Authorization: Bearer <bot-token>`，后端校验 SHA-256 哈希。
- 心跳：后端识别 `{"type":"heartbeat"}` 并刷新超时；心跳超时（默认 90s）主动断开并写日志。
- 保活：后端每 20s 向客户端发送 `{"event":"ping"}`，确保反向代理（Nginx `proxy_read_timeout` 默认 60s）不会因长时间无服务端数据而断开连接。
- 事件：`article_updated`（文章更新）、`server_updated`（服务器 create/update/delete）。

## 开发

```bash
uv sync          # 安装依赖（含 aiohttp）
uv run python scripts/keepalive_test.py   # WS 保活端到端验证（需本地后端）
```

`scripts/keepalive_test.py` 会启动真实 WebSocket 连接，验证服务端 20s 保活 ping 与 70s 连接存活（管理员密码通过 `NECORE_ADMIN_PASSWORD` 环境变量传入，默认读取后端启动日志打印的初始密码）。

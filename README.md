# astrbot_plugin_necore_ws

把 necore 后端 `/necore/bots/ws/updates` 的 WebSocket 更新消息转发到订阅的 AstrBot 会话，主要面向 QQ / OneBot v11（AstrBot 中的 `aiocqhttp` 适配器）。

## 功能

- 支持同时连接多个 necore WebSocket。
- 支持每个连接独立配置 `name`、`url`、`token`、`identifier`、心跳间隔。
- 定时向后端发送心跳：`{"type":"heartbeat", ...}`。
- 检测到 `article_updated` 后推送美观的文本通知。
- 支持当前群聊/私聊订阅开关。
- 支持查看所有 WebSocket 的连接状态。
- 支持主动连接、断开、重载配置。

## 安装

将本目录放入：

```text
AstrBot/data/plugins/astrbot_plugin_necore_ws
```

或将 zip 包上传到 AstrBot WebUI 的插件安装页面。

安装依赖：

```bash
pip install -r requirements.txt
```

## 配置

在 AstrBot WebUI 插件配置中修改 `websockets_json`，示例：

```json
[
  {
    "name": "main",
    "url": "ws://127.0.0.1:5173/necore/bots/ws/updates",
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
- 默认 `append_identifier=true`，所以最终连接地址会变成：

```text
ws://127.0.0.1:3000/necore/bots/ws/updates/astrbot-main
```

- 如果你希望完全自定义地址，可以写：

```json
{
  "url": "wss://example.com/necore/bots/ws/updates/{identifier}",
  "append_identifier": false
}
```

## 指令

所有指令默认需要 AstrBot 管理员权限。

```text
/necorebot help
/necorebot sub on [来源|all]
/necorebot sub off [来源|all]
/necorebot sub status
/necorebot subscribers
/necorebot status
/necorebot connect <来源|all>
/necorebot disconnect <来源|all>
/necorebot reload
/necorebot store
```

也可以使用别名：

```text
/nbot status
```

## 后端要求

推荐将 necore WebSocket 路由改成：

```text
GET /necore/bots/ws/updates/:identifier
```

并在后端识别插件发送的心跳消息：

```json
{"type":"heartbeat","identifier":"astrbot-main","source":"main","time":1710000000}
```

如果心跳超时，后端应主动关闭连接并写入日志。

"""AstrBot plugin: bridge necore /bots WebSocket updates to QQ/OneBot chats.

Commands:
  /necorebot sub on|off [source|all]   订阅/退订当前会话
  /necorebot sub status               查看当前会话订阅
  /necorebot subscribers              查看所有订阅会话
  /necorebot status                   查看连接状态
  /necorebot connect|disconnect <source|all>
  /necorebot reload                   重载配置
  /necorebot store                    查看持久化文件位置

设计约定：
- 群内命令与推送只输出必要信息；完整细节写 AstrBot 控制台（logger）。
- WebSocket 采用指数退避 + 抖动重连，配合后端服务端 ping 保持连接稳定。
"""

import asyncio
import contextlib
import json
import random
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote

import aiohttp
from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.star import Context, Star

PLUGIN_NAME = "astrbot_plugin_necore_ws"
STORE_FILENAME = "subscriptions.json"
STORE_VERSION = 1

# 相邻两次连接状态通知的最小间隔（秒），防止断连抖动刷屏。
MIN_STATE_NOTIFY_INTERVAL = 60.0

CATEGORY_NAMES = {
    "activity": "活动",
    "information": "资讯",
    "notice": "公告",
    "magazine": "社刊",
}


def now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def short_text(value: str, max_len: int = 80) -> str:
    value = str(value or "")
    if len(value) <= max_len:
        return value
    return value[: max_len - 1] + "…"


def as_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.lower() in {"1", "true", "yes", "y", "on", "enable", "enabled"}
    if value is None:
        return default
    return bool(value)


def as_int(value: Any, default: int, minimum: Optional[int] = None) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = default
    if minimum is not None:
        parsed = max(minimum, parsed)
    return parsed


def ensure_ws_scheme(url: str) -> str:
    url = (url or "").strip()
    if url.startswith("http://"):
        return "ws://" + url[len("http://") :]
    if url.startswith("https://"):
        return "wss://" + url[len("https://") :]
    return url


@dataclass
class WebSocketRuntime:
    name: str
    config: Dict[str, Any]
    task: Optional[asyncio.Task] = None
    stop_event: Optional[asyncio.Event] = None
    ws: Optional[aiohttp.ClientWebSocketResponse] = None
    status: str = "stopped"
    connected_at: str = ""
    last_message_at: str = ""
    last_heartbeat_at: str = ""
    last_error: str = ""
    reconnect_count: int = 0
    manual_stopped: bool = False

    def is_task_alive(self) -> bool:
        return self.task is not None and not self.task.done()


class NecoreWebSocketBridge(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config or {}
        self.runtimes: Dict[str, WebSocketRuntime] = {}
        self.http_session: Optional[aiohttp.ClientSession] = None
        self.store_path = self._resolve_store_path()
        self._migrate_legacy_store()
        self.store = self._load_store()
        self._last_state_notify: Dict[str, float] = {}
        logger.info(f"[necorebot] subscription store: {self.store_path}")
        self._sync_runtimes_from_config()
        asyncio.create_task(self._auto_start())

    # ---------- AstrBot commands ----------

    @filter.command_group("necorebot", alias={"nbot"})
    def necorebot(self):
        """necore WebSocket 更新推送管理。"""
        pass

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("help")
    async def cmd_help(self, event: AstrMessageEvent):
        """查看 necorebot 插件帮助。"""
        yield event.plain_result(self._help_text())

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("sub")
    async def cmd_sub(self, event: AstrMessageEvent):
        """订阅或取消当前群聊/私聊的更新推送。"""
        args = self._args_after_subcommand(event, "sub")
        action = args[0].lower() if args else "status"
        source = args[1] if len(args) >= 2 else "all"

        if action in {"on", "enable", "开启", "订阅"}:
            text = self._set_subscription(event, enabled=True, source=source)
        elif action in {"off", "disable", "关闭", "取消"}:
            text = self._set_subscription(event, enabled=False, source=source)
        elif action in {"status", "list", "查看", "状态", "列表"}:
            text = self._subscription_status_for_event(event)
        else:
            text = "⚠️ 无法识别的订阅操作。\n\n" + self._sub_usage()

        yield event.plain_result(text)

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("subscribers")
    async def cmd_subscribers(self, event: AstrMessageEvent):
        """查看所有已记录的订阅会话。"""
        yield event.plain_result(self._all_subscribers_text())

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("status")
    async def cmd_status(self, event: AstrMessageEvent):
        """查看所有 WebSocket 连接状态（群内摘要，详情在控制台）。"""
        self._log_status_detail()
        yield event.plain_result(self._status_text())

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("connect")
    async def cmd_connect(self, event: AstrMessageEvent):
        """主动打开一个或全部 WebSocket 连接。"""
        args = self._args_after_subcommand(event, "connect")
        target = args[0] if args else "all"
        result = await self._start_target(target, manual=True)
        yield event.plain_result(result)

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("disconnect")
    async def cmd_disconnect(self, event: AstrMessageEvent):
        """主动断开一个或全部 WebSocket 连接。"""
        args = self._args_after_subcommand(event, "disconnect")
        target = args[0] if args else "all"
        result = await self._stop_target(target, manual=True)
        yield event.plain_result(result)

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("reload")
    async def cmd_reload(self, event: AstrMessageEvent):
        """重新读取插件配置并同步 WebSocket 连接。"""
        await self._reload_runtimes()
        self._log_status_detail()
        yield event.plain_result("✅ 已重新读取配置并同步连接。\n\n" + self._status_text())

    @filter.permission_type(filter.PermissionType.ADMIN)
    @necorebot.command("store")
    async def cmd_store(self, event: AstrMessageEvent):
        """查看订阅状态持久化文件位置。"""
        subscriptions = self._get_subscriptions()
        enabled_count = len([rec for rec in subscriptions.values() if rec.get("enabled")])

        lines = [
            "💾 订阅持久化",
            f"文件：{self.store_path}",
            f"订阅记录：{len(subscriptions)}（启用 {enabled_count}）",
        ]

        yield event.plain_result("\n".join(lines))

    # ---------- config / storage ----------

    def _resolve_store_path(self) -> Path:
        """
        订阅状态必须保存到 AstrBot data 目录，而不是插件目录。
        默认路径：data/plugin_data/astrbot_plugin_necore_ws/subscriptions.json
        如果配置了 subscription_store_path，则优先使用该路径。
        """
        configured = str(self._get_config_value("subscription_store_path", "") or "").strip()

        if configured:
            path = Path(configured).expanduser()
            if path.suffix.lower() != ".json":
                path = path / STORE_FILENAME
            path.parent.mkdir(parents=True, exist_ok=True)
            return path

        base = self._resolve_astrbot_data_dir()
        store_dir = base / "plugin_data" / PLUGIN_NAME
        store_dir.mkdir(parents=True, exist_ok=True)
        return store_dir / STORE_FILENAME

    def _resolve_astrbot_data_dir(self) -> Path:
        try:
            from astrbot.core.utils.astrbot_path import get_astrbot_data_path

            data_path = Path(get_astrbot_data_path()).expanduser()
            data_path.mkdir(parents=True, exist_ok=True)
            return data_path
        except Exception as exc:
            logger.warning(f"[necorebot] get_astrbot_data_path unavailable, fallback resolving data dir: {exc}")

        current_file = Path(__file__).resolve()

        for parent in current_file.parents:
            if parent.name == "plugins" and parent.parent.name == "data":
                return parent.parent

            candidate = parent / "data"
            if (candidate / "plugins").exists() or (candidate / "config").exists():
                candidate.mkdir(parents=True, exist_ok=True)
                return candidate

        fallback = Path.cwd() / "data"
        fallback.mkdir(parents=True, exist_ok=True)
        return fallback

    def _legacy_store_paths(self) -> List[Path]:
        plugin_dir = Path(__file__).resolve().parent
        return [
            plugin_dir / "data" / STORE_FILENAME,
            plugin_dir / STORE_FILENAME,
        ]

    def _migrate_legacy_store(self) -> None:
        if self.store_path.exists():
            return

        for legacy_path in self._legacy_store_paths():
            if not legacy_path.exists():
                continue

            try:
                self.store_path.parent.mkdir(parents=True, exist_ok=True)
                self.store_path.write_text(legacy_path.read_text(encoding="utf-8"), encoding="utf-8")
                logger.info(f"[necorebot] migrated subscription store: {legacy_path} -> {self.store_path}")
                return
            except Exception as exc:
                logger.warning(f"[necorebot] failed to migrate legacy subscription store {legacy_path}: {exc}")

    def _empty_store(self) -> Dict[str, Any]:
        return {
            "version": STORE_VERSION,
            "subscriptions": {},
        }

    def _normalize_store(self, data: Any) -> Dict[str, Any]:
        if not isinstance(data, dict):
            return self._empty_store()

        subscriptions = data.get("subscriptions")
        if not isinstance(subscriptions, dict):
            subscriptions = {}

        normalized_subscriptions: Dict[str, Any] = {}

        for origin, record in subscriptions.items():
            if not isinstance(record, dict):
                continue

            sources = record.get("sources") or []
            if not isinstance(sources, list):
                sources = []

            normalized_subscriptions[str(origin)] = {
                "enabled": as_bool(record.get("enabled"), False),
                "label": str(record.get("label") or "未知会话"),
                "sources": [str(source) for source in sources if str(source).strip()],
                "created_at": str(record.get("created_at") or record.get("updated_at") or now_text()),
                "updated_at": str(record.get("updated_at") or now_text()),
            }

        return {
            "version": STORE_VERSION,
            "subscriptions": normalized_subscriptions,
        }

    def _load_store(self) -> Dict[str, Any]:
        if not self.store_path.exists():
            return self._empty_store()

        try:
            data = json.loads(self.store_path.read_text(encoding="utf-8"))
            return self._normalize_store(data)
        except Exception as exc:
            logger.warning(f"[necorebot] failed to load subscriptions from {self.store_path}: {exc}")

            broken_path = self.store_path.with_suffix(f".broken.{int(time.time())}.json")
            try:
                self.store_path.replace(broken_path)
                logger.warning(f"[necorebot] broken subscription store moved to {broken_path}")
            except Exception:
                pass

            return self._empty_store()

    def _save_store(self) -> bool:
        try:
            self.store = self._normalize_store(self.store)
            self.store_path.parent.mkdir(parents=True, exist_ok=True)

            tmp = self.store_path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(self.store, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            tmp.replace(self.store_path)

            logger.info(f"[necorebot] subscription store saved: {self.store_path}")
            return True
        except Exception as exc:
            logger.error(f"[necorebot] failed to save subscription store {self.store_path}: {exc}")
            return False

    def _get_config_value(self, key: str, default: Any) -> Any:
        try:
            value = self.config.get(key, default)
        except AttributeError:
            value = default
        return default if value is None else value

    def _parse_sources(self) -> List[Dict[str, Any]]:
        raw = self._get_config_value("websockets_json", "[]")
        if isinstance(raw, str):
            try:
                parsed = json.loads(raw or "[]")
            except json.JSONDecodeError as exc:
                logger.error(f"[necorebot] websockets_json is invalid JSON: {exc}")
                return []
        else:
            parsed = raw

        if not isinstance(parsed, list):
            logger.error("[necorebot] websockets_json must be a JSON array")
            return []

        sources: List[Dict[str, Any]] = []
        used_names: Set[str] = set()
        for index, item in enumerate(parsed):
            if not isinstance(item, dict):
                continue

            name = str(item.get("name") or f"ws{index + 1}").strip()
            if not name:
                name = f"ws{index + 1}"
            if name in used_names:
                name = f"{name}-{index + 1}"
            used_names.add(name)

            url = str(item.get("url") or "").strip()
            token = str(item.get("token") or "").strip()
            identifier = str(item.get("identifier") or f"astrbot-{name}").strip()
            enabled = as_bool(item.get("enabled"), True)

            if not url:
                logger.warning(f"[necorebot] source {name} skipped: missing url")
                continue

            sources.append(
                {
                    **item,
                    "name": name,
                    "url": ensure_ws_scheme(url),
                    "token": token,
                    "identifier": identifier,
                    "enabled": enabled,
                    "append_identifier": as_bool(item.get("append_identifier"), True),
                    "heartbeat_interval_seconds": as_int(
                        item.get("heartbeat_interval_seconds"),
                        self.heartbeat_interval_seconds,
                        minimum=5,
                    ),
                }
            )

        return sources

    @property
    def heartbeat_interval_seconds(self) -> int:
        return as_int(self._get_config_value("heartbeat_interval_seconds", 30), 30, minimum=5)

    @property
    def reconnect_interval_seconds(self) -> int:
        return as_int(self._get_config_value("reconnect_interval_seconds", 5), 5, minimum=3)

    @property
    def reconnect_max_interval_seconds(self) -> int:
        return as_int(self._get_config_value("reconnect_max_interval_seconds", 120), 120, minimum=10)

    @property
    def connect_on_start(self) -> bool:
        return as_bool(self._get_config_value("connect_on_start", True), True)

    @property
    def notify_connection_changes(self) -> bool:
        return as_bool(self._get_config_value("notify_connection_changes", False), False)

    @property
    def include_raw_json_for_unknown_events(self) -> bool:
        return as_bool(self._get_config_value("include_raw_json_for_unknown_events", False), False)

    @property
    def website_base_url(self) -> str:
        return str(self._get_config_value("website_base_url", "https://nmo.net.cn") or "https://nmo.net.cn").rstrip("/")

    def _sync_runtimes_from_config(self) -> None:
        sources = self._parse_sources()
        new_names = {item["name"] for item in sources}

        for name in list(self.runtimes.keys()):
            if name not in new_names:
                runtime = self.runtimes[name]
                runtime.manual_stopped = True
                if runtime.stop_event:
                    runtime.stop_event.set()
                if runtime.ws and not runtime.ws.closed:
                    asyncio.create_task(runtime.ws.close())
                del self.runtimes[name]

        for source in sources:
            name = source["name"]
            runtime = self.runtimes.get(name)
            if runtime is None:
                self.runtimes[name] = WebSocketRuntime(name=name, config=source)
            else:
                runtime.config = source

    async def _reload_runtimes(self) -> None:
        old_running = {name for name, rt in self.runtimes.items() if rt.is_task_alive() and not rt.manual_stopped}
        self._sync_runtimes_from_config()

        for name, runtime in self.runtimes.items():
            if name in old_running and runtime.config.get("enabled", True) and not runtime.is_task_alive():
                await self._start_source(name, manual=False)

    async def _auto_start(self) -> None:
        await asyncio.sleep(0.5)
        if not self.connect_on_start:
            return
        for name, runtime in list(self.runtimes.items()):
            if runtime.config.get("enabled", True):
                await self._start_source(name, manual=False)

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self.http_session is None or self.http_session.closed:
            timeout = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=None)
            self.http_session = aiohttp.ClientSession(timeout=timeout)
        return self.http_session

    # ---------- subscription commands ----------

    def _origin_label(self, event: AstrMessageEvent) -> str:
        message_obj = getattr(event, "message_obj", None)
        group_id = getattr(message_obj, "group_id", "") if message_obj else ""
        if group_id:
            return f"群聊 {group_id}"

        try:
            sender_id = event.get_sender_id()
        except Exception:
            sender_id = ""
        return f"私聊 {sender_id or 'unknown'}"

    def _get_subscriptions(self) -> Dict[str, Any]:
        subscriptions = self.store.setdefault("subscriptions", {})
        if not isinstance(subscriptions, dict):
            self.store["subscriptions"] = {}
        return self.store["subscriptions"]

    def _set_subscription(self, event: AstrMessageEvent, enabled: bool, source: str = "all") -> str:
        origin = event.unified_msg_origin
        subscriptions = self._get_subscriptions()
        record = subscriptions.setdefault(
            origin,
            {
                "enabled": False,
                "label": self._origin_label(event),
                "sources": [],
                "created_at": now_text(),
                "updated_at": now_text(),
            },
        )

        record.setdefault("created_at", now_text())
        record["label"] = self._origin_label(event)
        record["updated_at"] = now_text()

        source = (source or "all").strip()
        source_names = self._source_names()
        valid_target = source == "all" or source in source_names
        if not valid_target:
            return f"⚠️ 不存在名为 {source} 的 WebSocket。\n可用来源：{', '.join(source_names) or '暂无'}"

        if source == "all":
            record["enabled"] = enabled
            if enabled:
                record["sources"] = []

            if not self._save_store():
                return "⚠️ 订阅状态已在内存中修改，但写入持久化文件失败。请查看 AstrBot 日志。"

            return self._subscription_status_for_event(
                event,
                prefix="✅ 已开启全部来源订阅。" if enabled else "✅ 已关闭当前会话订阅。",
            )

        current_sources = record.get("sources")
        if not isinstance(current_sources, list):
            current_sources = []

        if enabled:
            record["enabled"] = True
            if not current_sources:
                current_sources = [source]
            elif source not in current_sources:
                current_sources.append(source)
        else:
            if not current_sources:
                current_sources = [name for name in source_names if name != source]
            else:
                current_sources = [name for name in current_sources if name != source]
            if not current_sources:
                record["enabled"] = False

        record["sources"] = current_sources

        if not self._save_store():
            return "⚠️ 订阅状态已在内存中修改，但写入持久化文件失败。请查看 AstrBot 日志。"

        action_text = "开启" if enabled else "关闭"
        return self._subscription_status_for_event(event, prefix=f"✅ 已{action_text}来源 {source} 的订阅。")

    def _subscription_status_for_event(self, event: AstrMessageEvent, prefix: str = "") -> str:
        origin = event.unified_msg_origin
        record = self._get_subscriptions().get(origin)
        if not record or not record.get("enabled"):
            body = f"📭 当前会话未订阅。\n会话：{self._origin_label(event)}"
        else:
            sources = record.get("sources") or []
            source_text = "全部来源" if not sources else "、".join(sources)
            body = f"📬 已订阅\n会话：{record.get('label') or self._origin_label(event)}\n来源：{source_text}"
        return f"{prefix}\n\n{body}" if prefix else body

    def _all_subscribers_text(self) -> str:
        subscriptions = self._get_subscriptions()
        enabled_items = [(origin, rec) for origin, rec in subscriptions.items() if rec.get("enabled")]
        if not enabled_items:
            return "📭 当前没有启用中的订阅会话。"

        lines = ["📬 订阅会话"]
        for index, (_origin, rec) in enumerate(enabled_items, start=1):
            sources = rec.get("sources") or []
            source_text = "全部来源" if not sources else "、".join(sources)
            lines.append(f"{index}. {rec.get('label', '未知会话')}｜{source_text}")
        return "\n".join(lines)

    def _sub_usage(self) -> str:
        return "\n".join(
            [
                "订阅命令：",
                "  /necorebot sub on [来源|all]",
                "  /necorebot sub off [来源|all]",
                "  /necorebot sub status",
            ]
        )

    # ---------- connection management ----------

    def _source_names(self) -> List[str]:
        return list(self.runtimes.keys())

    def _resolve_target_names(self, target: str) -> List[str]:
        target = (target or "all").strip()
        if target == "all":
            return self._source_names()
        return [target] if target in self.runtimes else []

    async def _start_target(self, target: str, manual: bool) -> str:
        names = self._resolve_target_names(target)
        if not names:
            return f"⚠️ 没有找到 WebSocket：{target}\n可用来源：{', '.join(self._source_names()) or '暂无'}"

        results = []
        for name in names:
            ok, msg = await self._start_source(name, manual=manual)
            results.append(("✅" if ok else "ℹ️") + f" {name}: {msg}")
        return "\n".join(results)

    async def _start_source(self, name: str, manual: bool) -> tuple[bool, str]:
        runtime = self.runtimes.get(name)
        if runtime is None:
            return False, "来源不存在"
        if not runtime.config.get("enabled", True):
            return False, "配置中已禁用"
        if runtime.is_task_alive():
            return False, f"已在运行（{runtime.status}）"

        runtime.manual_stopped = False if manual else runtime.manual_stopped
        runtime.stop_event = asyncio.Event()
        runtime.task = asyncio.create_task(self._connection_loop(runtime))
        return True, "已启动连接任务"

    async def _stop_target(self, target: str, manual: bool) -> str:
        names = self._resolve_target_names(target)
        if not names:
            return f"⚠️ 没有找到 WebSocket：{target}\n可用来源：{', '.join(self._source_names()) or '暂无'}"

        results = []
        for name in names:
            ok, msg = await self._stop_source(name, manual=manual)
            results.append(("✅" if ok else "ℹ️") + f" {name}: {msg}")
        return "\n".join(results)

    async def _stop_source(self, name: str, manual: bool) -> tuple[bool, str]:
        runtime = self.runtimes.get(name)
        if runtime is None:
            return False, "来源不存在"

        if manual:
            runtime.manual_stopped = True
        if runtime.stop_event:
            runtime.stop_event.set()
        if runtime.ws and not runtime.ws.closed:
            await runtime.ws.close()

        if runtime.task and not runtime.task.done():
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(runtime.task, timeout=5)

        runtime.status = "stopped"
        runtime.connected_at = ""
        return True, "已断开"

    def _build_ws_url(self, runtime: WebSocketRuntime) -> str:
        cfg = runtime.config
        url = ensure_ws_scheme(str(cfg.get("url") or "").strip())
        identifier = quote(str(cfg.get("identifier") or f"astrbot-{runtime.name}"), safe="")

        if "{identifier}" in url:
            return url.replace("{identifier}", identifier)

        if as_bool(cfg.get("append_identifier"), True):
            return url.rstrip("/") + "/" + identifier

        return url

    def _reconnect_delay(self, attempt: int) -> float:
        """指数退避 + 抖动：5s -> 10s -> 20s -> ... -> 上限 120s。"""
        base = self.reconnect_interval_seconds
        cap = self.reconnect_max_interval_seconds
        delay = min(base * (2 ** (attempt - 1)), cap)
        jitter = delay * 0.2 * (random.random() * 2 - 1)
        return max(3.0, delay + jitter)

    async def _connection_loop(self, runtime: WebSocketRuntime) -> None:
        attempt = 0
        while runtime.stop_event and not runtime.stop_event.is_set():
            runtime.status = "connecting"
            runtime.last_error = ""
            ws_url = self._build_ws_url(runtime)
            try:
                session = await self._ensure_session()
                headers = {}
                token = str(runtime.config.get("token") or "").strip()
                if token:
                    headers["Authorization"] = f"Bearer {token}"

                # heartbeat=20：aiohttp 协议级 PING 帧，维持 TCP/NAT 保活；
                # 服务端也会定期发送应用层 ping，避免反向代理读超时断开。
                async with session.ws_connect(
                    ws_url,
                    headers=headers,
                    heartbeat=20,
                    autoping=True,
                    timeout=15,
                ) as ws:
                    runtime.ws = ws
                    runtime.status = "connected"
                    runtime.connected_at = now_text()
                    runtime.last_error = ""
                    attempt = 0
                    logger.info(f"[necorebot] connected {runtime.name} -> {ws_url}")
                    await self._notify_state_change(runtime, "connected", f"✅ {runtime.name} 已连接")

                    heartbeat_task = asyncio.create_task(self._heartbeat_loop(runtime, ws))
                    try:
                        async for msg in ws:
                            if runtime.stop_event and runtime.stop_event.is_set():
                                break
                            await self._handle_ws_message(runtime, msg)
                    finally:
                        heartbeat_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await heartbeat_task

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                runtime.last_error = short_text(str(exc), 200)
                runtime.status = "error"
                logger.warning(f"[necorebot] websocket {runtime.name} error: {exc}")
                await self._notify_state_change(runtime, "error", f"⚠️ {runtime.name} 连接异常：{runtime.last_error}")
            finally:
                runtime.ws = None
                runtime.connected_at = ""

            if runtime.stop_event and runtime.stop_event.is_set():
                break

            attempt += 1
            runtime.reconnect_count += 1
            runtime.status = "reconnecting"
            delay = self._reconnect_delay(attempt)
            logger.warning(f"[necorebot] {runtime.name} 将在 {delay:.0f}s 后重连（第 {attempt} 次）")
            await asyncio.sleep(delay)

        runtime.status = "stopped"

    async def _notify_state_change(self, runtime: WebSocketRuntime, state: str, message: str) -> None:
        """连接状态变化通知：默认关闭；开启时同一来源 60s 内最多推送一次，防抖动刷屏。"""
        if not self.notify_connection_changes:
            return
        now = time.monotonic()
        last = self._last_state_notify.get(runtime.name, 0.0)
        if now - last < MIN_STATE_NOTIFY_INTERVAL:
            return
        self._last_state_notify[runtime.name] = now
        await self._dispatch_to_subscribers(runtime.name, message)

    async def _heartbeat_loop(self, runtime: WebSocketRuntime, ws: aiohttp.ClientWebSocketResponse) -> None:
        interval = as_int(runtime.config.get("heartbeat_interval_seconds"), self.heartbeat_interval_seconds, minimum=5)
        identifier = str(runtime.config.get("identifier") or f"astrbot-{runtime.name}")

        while not ws.closed:
            await asyncio.sleep(interval)
            payload = {
                "type": "heartbeat",
                "identifier": identifier,
                "source": runtime.name,
                "time": int(time.time()),
            }
            await ws.send_json(payload)
            runtime.last_heartbeat_at = now_text()

    async def _handle_ws_message(self, runtime: WebSocketRuntime, msg: aiohttp.WSMessage) -> None:
        if msg.type == aiohttp.WSMsgType.TEXT:
            text = msg.data
        elif msg.type == aiohttp.WSMsgType.BINARY:
            text = msg.data.decode("utf-8", errors="replace")
        elif msg.type == aiohttp.WSMsgType.ERROR:
            raise RuntimeError(str(runtime.ws.exception() if runtime.ws else "websocket error"))
        elif msg.type in {aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE}:
            logger.info(f"[necorebot] websocket {runtime.name} closed by remote")
            return
        else:
            logger.debug(f"[necorebot] websocket {runtime.name} ignored message type: {msg.type}")
            return

        runtime.last_message_at = now_text()

        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            payload = {"event": "raw_message", "data": text}
            logger.warning(
                f"[necorebot] received non-json message from {runtime.name}: "
                f"{short_text(text, 300)}"
            )

        event_name = str(payload.get("event") or payload.get("type") or "message")

        if event_name in {"heartbeat", "heartbeat_ack", "pong", "ping"}:
            logger.debug(f"[necorebot] received heartbeat-like message from {runtime.name}: {event_name}")
            return

        logger.info(
            f"[necorebot] received event from {runtime.name}: "
            f"event={event_name}, summary={self._payload_summary(payload)}"
        )

        message = self._format_update_message(runtime.name, payload)
        if not message:
            logger.info(f"[necorebot] event {event_name} from {runtime.name} has no chat message, skipped")
            return

        sent_count = await self._dispatch_to_subscribers(runtime.name, message)

        logger.info(
            f"[necorebot] handled event from {runtime.name}: "
            f"event={event_name}, pushed_to={sent_count} subscriber(s)"
        )

    # ---------- message formatting / dispatch ----------

    def _payload_summary(self, payload: Dict[str, Any]) -> str:
        event_name = str(payload.get("event") or payload.get("type") or "message")
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}

        if event_name == "article_updated":
            title = data.get("title") or "未命名文章"
            article_id = data.get("id") or data.get("ID") or ""
            category = data.get("category") or "未分类"

            parts = [f"title={short_text(title, 80)}", f"category={category}"]
            if article_id:
                parts.append(f"id={article_id}")
            return ", ".join(parts)

        if event_name == "server_updated":
            name = data.get("name") or "未命名服务器"
            action = data.get("action") or "update"
            return f"action={action}, name={short_text(name, 60)}"

        return short_text(json.dumps(payload, ensure_ascii=False), 300)

    def _format_update_message(self, source: str, payload: Dict[str, Any]) -> str:
        """
        生成推送到群聊的消息。返回空字符串表示该事件不产生群消息。
        完整事件细节由调用方写入控制台日志。
        """
        event_name = str(payload.get("event") or payload.get("type") or "update")
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}

        if event_name == "article_updated":
            title = data.get("title") or "未命名文章"
            brief = data.get("brief") or ""
            category = data.get("category") or ""
            article_id = data.get("id") or ""

            category_name = CATEGORY_NAMES.get(category, category or "文章")
            lines = [f"📰 新{category_name}《{short_text(title, 50)}》"]
            if brief:
                lines.append(short_text(brief, 80))
            if article_id:
                lines.append(f"🔗 {self.website_base_url}/news/detail/{article_id}")
            return "\n".join(lines)

        if event_name == "server_updated":
            name = data.get("name") or "未命名服务器"
            action = str(data.get("action") or "update")
            action_text = {
                "create": "🖥 新服务器上线",
                "delete": "🖥 服务器下线",
                "update": "🖥 服务器信息更新",
            }.get(action, "🖥 服务器更新")

            lines = [f"{action_text}：{short_text(name, 50)}"]
            if action != "delete":
                description = data.get("description") or ""
                if description:
                    lines.append(short_text(description, 60))
            lines.append(f"🔗 {self.website_base_url}/list")
            return "\n".join(lines)

        # 未知事件：默认不打扰群聊，调试时可通过配置附带原始 JSON。
        if self.include_raw_json_for_unknown_events:
            return "\n".join(
                [
                    f"🔔 未知事件：{event_name}",
                    short_text(json.dumps(payload, ensure_ascii=False), 800),
                ]
            )
        return ""

    async def _dispatch_to_subscribers(self, source: str, message: str) -> int:
        subscriptions = self._get_subscriptions()
        tasks = []
        target_origins = []

        for origin, rec in subscriptions.items():
            if not rec.get("enabled"):
                continue

            sources = rec.get("sources") or []
            if sources and source not in sources:
                continue

            target_origins.append(origin)
            tasks.append(self._safe_send(origin, message))

        if not tasks:
            logger.info(f"[necorebot] no subscriber matched source={source}; message will not be sent")
            return 0

        logger.info(f"[necorebot] dispatching message from source={source} to {len(target_origins)} subscriber(s)")

        results = await asyncio.gather(*tasks, return_exceptions=True)

        success_count = 0
        for origin, result in zip(target_origins, results):
            if isinstance(result, Exception):
                logger.warning(f"[necorebot] failed to send message to {origin}: {result}")
                continue

            if result:
                success_count += 1
            else:
                logger.warning(f"[necorebot] failed to send message to {origin}")

        return success_count

    async def _safe_send(self, unified_msg_origin: str, text: str) -> bool:
        try:
            chain = MessageChain().message(text)
            await self.context.send_message(unified_msg_origin, chain)
            logger.info(f"[necorebot] message sent to {unified_msg_origin}")
            return True
        except Exception as exc:
            logger.warning(f"[necorebot] failed to send message to {unified_msg_origin}: {exc}")
            return False

    # ---------- text helpers ----------

    def _args_after_subcommand(self, event: AstrMessageEvent, subcommand: str) -> List[str]:
        text = (event.message_str or "").strip()
        parts = text.split()
        if not parts:
            return []

        lowered = [part.lower().lstrip("/") for part in parts]
        subcommand = subcommand.lower()
        if subcommand in lowered:
            index = lowered.index(subcommand)
            return parts[index + 1 :]

        if lowered[0] in {"necorebot", "nbot"}:
            return parts[1:]
        return parts

    def _status_text(self) -> str:
        if not self.runtimes:
            return "⚠️ 未配置任何 WebSocket。请检查插件配置 websockets_json。"

        icons = {
            "connected": "🟢",
            "connecting": "🟡",
            "reconnecting": "🟠",
            "error": "🔴",
            "stopped": "⚪",
        }
        lines = ["📡 连接状态"]
        for name, runtime in self.runtimes.items():
            status = runtime.status
            reconnect = f"｜重连{runtime.reconnect_count}次" if runtime.reconnect_count else ""
            lines.append(f"{icons.get(status, '⚪')} {name}｜{status}{reconnect}")
        return "\n".join(lines)

    def _log_status_detail(self) -> None:
        """完整连接状态写入控制台，群内只保留摘要。"""
        if not self.runtimes:
            logger.info("[necorebot] status: no websocket configured")
            return
        for name, runtime in self.runtimes.items():
            cfg = runtime.config
            logger.info(
                f"[necorebot] status {name}: "
                f"state={runtime.status}, enabled={cfg.get('enabled', True)}, "
                f"identifier={cfg.get('identifier', '-')}, "
                f"url={self._build_ws_url(runtime)}, "
                f"connected_at={runtime.connected_at or '-'}, "
                f"last_message_at={runtime.last_message_at or '-'}, "
                f"last_heartbeat_at={runtime.last_heartbeat_at or '-'}, "
                f"reconnect_count={runtime.reconnect_count}, "
                f"last_error={runtime.last_error or '-'}"
            )

    def _help_text(self) -> str:
        lines = [
            "🤖 necorebot 帮助",
            "━━━━━━━━━━━━",
            "/necorebot sub on [来源]   订阅当前会话",
            "/necorebot sub off [来源]   取消订阅",
            "/necorebot sub status      查看订阅",
            "/necorebot status          连接状态",
            "/necorebot connect|disconnect [来源|all]",
            "/necorebot reload          重载配置",
            "",
            f"当前来源：{', '.join(self._source_names()) or '暂无'}",
            "详细状态见 AstrBot 控制台日志。",
        ]
        return "\n".join(lines)

    async def terminate(self):
        """AstrBot unload hook."""
        for name in list(self.runtimes.keys()):
            await self._stop_source(name, manual=True)
        if self.http_session and not self.http_session.closed:
            await self.http_session.close()

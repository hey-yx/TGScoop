#!/usr/bin/env python3
"""本地网页管理界面：Telegram 登录、群聊选择、监听意向、最近命中。只监听 127.0.0.1。"""
from __future__ import annotations

import asyncio
import json
import os
import plistlib
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import notify
import watch

ROOT = watch.ROOT
WEB_INDEX = ROOT / "web" / "index.html"
CONFIG = ROOT / "config.json"
CRITERIA = ROOT / "criteria.md"
QR_PNG = ROOT / "data" / "login-qr.png"
HOST = "127.0.0.1"
PORT = int(os.environ.get("TG_WB_UI_PORT", "8765"))
CST = watch.CST

DEFAULT_SCHEDULE = {"scan_interval_minutes": 5, "digest_time": "21:00"}
SCHED_LOCK = threading.Lock()
SCHED_STATE: dict[str, float] = {"next_scan": 0.0, "next_digest": 0.0}
SCHED_WAKE = threading.Event()
SCHED_STOP = threading.Event()

AUTH = {"ts": 0.0, "ok": False, "user": ""}
AUTH_LOCK = threading.Lock()


def load_cfg() -> dict:
    return json.loads(CONFIG.read_text(encoding="utf-8"))


def save_cfg(cfg: dict) -> None:
    tmp = CONFIG.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, CONFIG)
    try:
        os.chmod(CONFIG, 0o600)
    except OSError:
        pass


def criteria_text(intent: dict) -> str:
    dirs = set(intent.get("directions") or ["buy"])
    products = "、".join(intent.get("product_terms") or ["关键词"])
    excludes = "、".join(intent.get("exclude_terms") or []) or "无"
    lines = [
        "# 群聊意向监听标准",
        "",
        f"监控对象：{products}。",
        "",
        "要提醒的消息：",
    ]
    if "buy" in dirs:
        lines.append("- 明确表达想获得、购买、收一个目标产品/服务，或问怎么买、求带、蹲一个、谁有、有没有渠道。")
    if "sell" in dirs:
        lines.append("- 明确出售、转让、出租、甩卖目标产品/服务，或带有价格和出售意思的消息。")
    if "buy" in dirs and "sell" not in dirs:
        lines.append("- 只关心求购，出售或转让消息不要提醒。")
    if "sell" in dirs and "buy" not in dirs:
        lines.append("- 只关心出售，求购消息不要提醒。")
    lines += [
        "",
        "不要提醒：普通使用讨论、教程求助、纯闲聊、广告、接码、无关内容。",
        "",
        f"排除词：{excludes}",
        "",
    ]
    note = (intent.get("note") or "").strip()
    if note:
        lines += ["补充说明：" + note, ""]
    return "\n".join(lines)


def write_criteria(intent: dict) -> None:
    CRITERIA.write_text(criteria_text(intent), encoding="utf-8")


def fmt_user(me) -> str:
    name = " ".join(x for x in [getattr(me, "first_name", None), getattr(me, "last_name", None)] if x) or ""
    un = getattr(me, "username", None) or ""
    return f"{name} @{un} (id={me.id})".strip()


def check_auth(force: bool = False) -> dict:
    snap = qrman.snapshot()
    if snap["state"] in ("starting", "waiting"):
        return {"ok": False, "user": "", "error": ""}
    with AUTH_LOCK:
        if not force and time.time() - AUTH["ts"] < 60:
            return {"ok": AUTH["ok"], "user": AUTH["user"], "error": ""}
    ok, user, err = False, "", ""
    try:
        async def run():
            client = watch.make_client(load_cfg())
            await client.connect()
            try:
                authed = await client.is_user_authorized()
                me = await client.get_me() if authed else None
                return authed, me
            finally:
                await client.disconnect()

        with watch.telegram_lock(timeout=3):
            ok, me = asyncio.run(run())
        user = fmt_user(me) if me else ""
    except TimeoutError as e:
        with AUTH_LOCK:
            if AUTH["ts"]:
                return {"ok": AUTH["ok"], "user": AUTH["user"], "error": ""}
        err = str(e)
        return {"ok": False, "user": "", "error": err}
    except Exception as e:  # noqa: BLE001
        err = f"{type(e).__name__}: {e}"
    with AUTH_LOCK:
        AUTH.update(ts=time.time(), ok=ok, user=user)
    return {"ok": ok, "user": user, "error": err}


def invalidate_auth() -> None:
    with AUTH_LOCK:
        AUTH["ts"] = 0.0


class QRManager:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.state = "idle"
        self.seq = 0
        self.error = ""
        self.user = ""
        self.thread: threading.Thread | None = None
        self._pw_event: threading.Event | None = None
        self._pw_value: str = ""

    def snapshot(self) -> dict:
        with self._lock:
            return {"state": self.state, "seq": self.seq, "error": self.error, "user": self.user}

    def _set(self, **kw) -> None:
        with self._lock:
            for k, v in kw.items():
                setattr(self, k, v)

    def submit_password(self, password: str) -> dict:
        with self._lock:
            if self.state != "password_required" or self._pw_event is None:
                return {"ok": False, "error": "当前不需要输入两步验证密码"}
            self._pw_value = password
            self._pw_event.set()
            return {"ok": True}

    def start(self) -> dict:
        with self._lock:
            alive = self.thread is not None and self.thread.is_alive()
            if alive and self.state in ("starting", "waiting", "password_required"):
                return {"state": self.state, "seq": self.seq, "error": self.error, "user": self.user}
            self.state = "starting"
            self.error = ""
            self.user = ""
            self._pw_event = None
            self._pw_value = ""
            self.thread = threading.Thread(target=self._thread_main, daemon=True)
            self.thread.start()
            return {"state": self.state, "seq": self.seq, "error": self.error, "user": self.user}

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run())
        except Exception as e:  # noqa: BLE001
            self._set(state="error", error=f"{type(e).__name__}: {e}")

    async def _run(self) -> None:
        from telethon.errors import SessionPasswordNeededError

        lockfile = ROOT / "data" / "login.lock"
        lockfile.parent.mkdir(parents=True, exist_ok=True)
        lockfile.write_text(str(os.getpid()), encoding="utf-8")
        cfg = load_cfg()
        client = watch.make_client(cfg)
        lock = watch.telegram_lock()
        lock.__enter__()
        try:
            await client.connect()
            if await client.is_user_authorized():
                me = await client.get_me()
                user = fmt_user(me)
                self._set(state="authorized", user=user, seq=self.seq + 1)
                with AUTH_LOCK:
                    AUTH.update(ts=time.time(), ok=True, user=user)
                return
            q = await client.qr_login()
            deadline = time.monotonic() + 300
            while time.monotonic() < deadline:
                tmp = QR_PNG.with_suffix(".tmp.png")
                subprocess.run(
                    ["qrencode", "-o", str(tmp), "-s", "8", "-m", "2", q.url],
                    check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
                os.replace(tmp, QR_PNG)
                self._set(state="waiting", seq=self.seq + 1, error="")
                try:
                    me = await q.wait()
                except asyncio.TimeoutError:
                    try:
                        await q.recreate()
                    except Exception as e:  # noqa: BLE001
                        self._set(state="error", error=f"二维码刷新失败：{type(e).__name__}: {e}")
                        return
                    continue
                except SessionPasswordNeededError:
                    ev = threading.Event()
                    with self._lock:
                        self._pw_event = ev
                        self._pw_value = ""
                        self.state = "password_required"
                        self.error = ""
                        self.seq += 1
                    ok_pw = await asyncio.to_thread(ev.wait, 180)
                    if not ok_pw:
                        self._set(state="timeout", error="两步验证密码输入超时，请重新扫码", seq=self.seq + 1)
                        return
                    me = await client.sign_in(password=self._pw_value)
                user = fmt_user(me)
                self._set(state="authorized", user=user, seq=self.seq + 1, error="")
                with AUTH_LOCK:
                    AUTH.update(ts=time.time(), ok=True, user=user)
                return
            self._set(state="timeout", error="二维码等待超时，请重新获取", seq=self.seq + 1)
        except Exception as e:  # noqa: BLE001
            self._set(state="error", error=f"{type(e).__name__}: {e}", seq=self.seq + 1)
        finally:
            try:
                await client.disconnect()
            except Exception:  # noqa: BLE001
                pass
            try:
                lock.__exit__(None, None, None)
            except Exception:  # noqa: BLE001
                pass
            try:
                lockfile.unlink(missing_ok=True)
            except OSError:
                pass


qrman = QRManager()



def _normalize_schedule(raw) -> dict:
    sched = raw if isinstance(raw, dict) else {}
    minutes = sched.get("scan_interval_minutes", DEFAULT_SCHEDULE["scan_interval_minutes"])
    try:
        minutes = int(minutes)
    except (TypeError, ValueError):
        minutes = DEFAULT_SCHEDULE["scan_interval_minutes"]
    if minutes < 1 or minutes > 60:
        minutes = DEFAULT_SCHEDULE["scan_interval_minutes"]
    digest_time = str(sched.get("digest_time") or DEFAULT_SCHEDULE["digest_time"]).strip()
    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", digest_time):
        digest_time = DEFAULT_SCHEDULE["digest_time"]
    return {"scan_interval_minutes": minutes, "digest_time": digest_time}


def get_schedule(cfg: dict) -> dict:
    return _normalize_schedule(cfg.get("schedule") or {})


def next_digest_ts(hhmm: str, now: float | None = None) -> float:
    hour, minute = (int(x) for x in hhmm.split(":"))
    base = time.time() if now is None else now
    dt = datetime.fromtimestamp(base, CST)
    target = dt.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if target.timestamp() <= base:
        target += timedelta(days=1)
    return target.timestamp()


def reset_scheduler_times(cfg: dict | None = None) -> None:
    sched = get_schedule(cfg or load_cfg())
    now = time.time()
    with SCHED_LOCK:
        SCHED_STATE["next_scan"] = now + sched["scan_interval_minutes"] * 60
        SCHED_STATE["next_digest"] = next_digest_ts(sched["digest_time"], now)
    SCHED_WAKE.set()


def read_schedule_state(cfg: dict | None = None) -> dict:
    cfg = cfg or load_cfg()
    sched = get_schedule(cfg)
    now = time.time()
    with SCHED_LOCK:
        next_scan = SCHED_STATE.get("next_scan") or now + sched["scan_interval_minutes"] * 60
        next_digest = SCHED_STATE.get("next_digest") or next_digest_ts(sched["digest_time"], now)
    return {
        "available": True,
        "error": "",
        "scan_interval_minutes": sched["scan_interval_minutes"],
        "digest_time": sched["digest_time"],
        "alert_next_run_at": datetime.fromtimestamp(next_scan, CST).isoformat(timespec="seconds"),
        "digest_next_run_at": datetime.fromtimestamp(next_digest, CST).isoformat(timespec="seconds"),
        "alert_next_ts": int(next_scan),
        "digest_next_ts": int(next_digest),
        "alert_enabled": True,
        "digest_enabled": True,
    }


def api_save_schedule(body: dict) -> tuple[int, dict]:
    if "scan_interval_minutes" not in body and "digest_time" not in body:
        return 400, {"ok": False, "error": "没有要保存的定时设置"}
    cfg = load_cfg()
    sched = get_schedule(cfg)
    if "scan_interval_minutes" in body:
        try:
            minutes = int(body.get("scan_interval_minutes"))
        except (TypeError, ValueError):
            return 400, {"ok": False, "error": "抓取间隔必须是整数分钟"}
        if minutes < 1 or minutes > 60:
            return 400, {"ok": False, "error": "抓取间隔需要在 1 到 60 分钟之间"}
        sched["scan_interval_minutes"] = minutes
    if "digest_time" in body:
        digest_time = str(body.get("digest_time") or "").strip()
        if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", digest_time):
            return 400, {"ok": False, "error": "每日汇总时间格式不对，应为 HH:MM，例如 21:00"}
        sched["digest_time"] = digest_time
    cfg["schedule"] = sched
    save_cfg(cfg)
    reset_scheduler_times(cfg)
    return 200, {"ok": True, "schedule": read_schedule_state(cfg)}


def _meta_put(db, key: str, value) -> None:
    watch.meta_set(db, key, value if isinstance(value, str) else json.dumps(value, ensure_ascii=False))
    db.commit()


def _notify_record(cfg: dict, text: str, kind: str, title: str) -> list[dict]:
    try:
        return notify.notify_all(cfg, text, kind=kind, title=title)
    except Exception as e:  # noqa: BLE001
        return [{"id": "", "name": "通知", "ok": False, "error": str(e)}]


def run_scheduled_scan() -> None:
    if (ROOT / "data" / "login.lock").exists():
        watch.log("scheduled scan skipped: login in progress")
        return
    now = int(time.time())
    cfg = load_cfg()
    db = watch.open_db(cfg)
    ok = False
    new: list[dict] = []
    err = ""
    try:
        with watch.telegram_lock(timeout=15):
            ok, new = asyncio.run(watch.do_tick(cfg, db))
        if ok:
            _meta_put(db, "last_auto_scan_ok", "1")
            _meta_put(db, "last_auto_error", "")
        else:
            err = "Telegram 未登录"
            invalidate_auth()
    except TimeoutError:
        err = "Telegram 连接被占用，稍后重试"
    except Exception as e:  # noqa: BLE001
        err = f"{type(e).__name__}: {e}"
    finally:
        try:
            _meta_put(db, "last_auto_scan_at", str(now))
            _meta_put(db, "last_auto_scan_new", str(len(new)))
            if err:
                _meta_put(db, "last_auto_scan_ok", "0")
                _meta_put(db, "last_auto_error", err)
        except Exception:  # noqa: BLE001
            pass
        db.close()
    if err:
        watch.log(f"scheduled scan error: {err}")
        return
    watch.log(f"scheduled scan ok new={len(new)}")
    if ok and new:
        max_text = int(cfg.get("max_monitor_text", 400) or 400)
        text = notify.format_alert(new, max_text)
        results = _notify_record(cfg, text, "alert", f"{watch.intent_label(cfg)} · 新消息")
        db = watch.open_db(cfg)
        try:
            _meta_put(db, "last_alert_at", str(int(time.time())))
            _meta_put(db, "last_alert_count", str(len(new)))
            _meta_put(db, "last_alert_result", results)
        finally:
            db.close()
        watch.log("alert notify " + json.dumps(results, ensure_ascii=False)[:400])


def run_digest() -> None:
    cfg = load_cfg()
    db = watch.open_db(cfg)
    try:
        text = watch.build_digest(db, 24, cfg)
    finally:
        db.close()
    results = _notify_record(cfg, text, "digest", f"{watch.intent_label(cfg)} · 每日汇总")
    db = watch.open_db(cfg)
    try:
        _meta_put(db, "last_digest_at", str(int(time.time())))
        _meta_put(db, "last_digest_result", results)
    finally:
        db.close()
    watch.log("digest notify " + json.dumps(results, ensure_ascii=False)[:400])


def scheduler_loop(stop_event: threading.Event) -> None:
    reset_scheduler_times()
    while not stop_event.is_set():
        now = time.time()
        cfg = load_cfg()
        sched = get_schedule(cfg)
        due_scan = False
        due_digest = False
        with SCHED_LOCK:
            if not SCHED_STATE.get("next_scan"):
                SCHED_STATE["next_scan"] = now + sched["scan_interval_minutes"] * 60
            if not SCHED_STATE.get("next_digest"):
                SCHED_STATE["next_digest"] = next_digest_ts(sched["digest_time"], now)
            if now >= SCHED_STATE["next_scan"]:
                due_scan = True
                SCHED_STATE["next_scan"] = now + sched["scan_interval_minutes"] * 60
            if now >= SCHED_STATE["next_digest"]:
                due_digest = True
                SCHED_STATE["next_digest"] = next_digest_ts(sched["digest_time"], now + 1)
            wait_for = max(1.0, min(SCHED_STATE["next_scan"] - now, SCHED_STATE["next_digest"] - now))
        if due_scan:
            run_scheduled_scan()
        if due_digest:
            run_digest()
        SCHED_WAKE.wait(timeout=min(wait_for, 30.0))
        SCHED_WAKE.clear()


def _parse_results(raw: str) -> list[dict]:
    try:
        val = json.loads(raw or "[]")
    except Exception:  # noqa: BLE001
        return []
    return val if isinstance(val, list) else []


def api_save_channel(body: dict) -> tuple[int, dict]:
    cfg = load_cfg()
    data = cfg.get("notify") if isinstance(cfg.get("notify"), dict) else {}
    channels = list(data.get("channels") or [])
    ch_id = str(body.get("id") or "").strip()
    existing = None
    idx = -1
    for i, ch in enumerate(channels):
        if str(ch.get("id") or "") == ch_id and ch_id:
            existing, idx = ch, i
            break
    if ch_id and existing is None:
        return 404, {"ok": False, "error": "通知渠道不存在，可能已被删除"}
    ch_type = str(body.get("type") or "").strip()
    if existing:
        if ch_type and ch_type != existing.get("type"):
            return 400, {"ok": False, "error": "通知渠道类型不能修改，要换类型请新建一条"}
        ch_type = str(existing.get("type") or "")
    if not ch_type:
        return 400, {"ok": False, "error": "请选择通知渠道类型"}
    meta = notify.CHANNEL_TYPES.get(ch_type)
    if not meta:
        return 400, {"ok": False, "error": "不支持的通知渠道类型"}
    merged = notify.merge_config(ch_type, body.get("config") or {}, existing.get("config") if existing else None)
    err = notify.validate_config(ch_type, merged)
    if err:
        return 400, {"ok": False, "error": err}
    name = str(body.get("name") or "").strip()
    if not name:
        name = str((existing or {}).get("name") or "").strip() or meta["label"]
    if "enabled" in body:
        enabled = bool(body.get("enabled"))
    else:
        enabled = bool(existing.get("enabled", True)) if existing else True
    now = int(time.time())
    channel = {
        "id": existing.get("id") if existing else notify.new_id(),
        "type": ch_type,
        "name": name,
        "enabled": enabled,
        "config": merged,
        "created_at": int(existing.get("created_at") or now) if existing else now,
        "updated_at": now,
    }
    if existing:
        channels[idx] = channel
    else:
        channels.append(channel)
    data["channels"] = channels
    cfg["notify"] = data
    save_cfg(cfg)
    return 200, {"ok": True, "channel": notify.public_channel(channel), "channels": [notify.public_channel(c) for c in channels]}


def api_delete_channel(body: dict) -> tuple[int, dict]:
    ch_id = str(body.get("id") or "").strip()
    if not ch_id:
        return 400, {"ok": False, "error": "缺少通知渠道 ID"}
    cfg = load_cfg()
    data = cfg.get("notify") if isinstance(cfg.get("notify"), dict) else {}
    channels = list(data.get("channels") or [])
    left = [ch for ch in channels if str(ch.get("id") or "") != ch_id]
    if len(left) == len(channels):
        return 404, {"ok": False, "error": "通知渠道不存在"}
    data["channels"] = left
    cfg["notify"] = data
    save_cfg(cfg)
    return 200, {"ok": True, "channels": [notify.public_channel(c) for c in left]}


def api_test_channel(body: dict) -> tuple[int, dict]:
    cfg = load_cfg()
    channels = list((cfg.get("notify") or {}).get("channels") or [])
    ch_id = str(body.get("id") or "").strip()
    existing = None
    if ch_id:
        existing = next((ch for ch in channels if str(ch.get("id") or "") == ch_id), None)
        if existing is None:
            return 404, {"ok": False, "error": "通知渠道不存在"}
    ch_type = str(body.get("type") or (existing or {}).get("type") or "").strip()
    if existing and ch_type != existing.get("type"):
        return 400, {"ok": False, "error": "通知渠道类型不能修改"}
    if ch_type not in notify.CHANNEL_TYPES:
        return 400, {"ok": False, "error": "不支持的通知渠道类型"}
    merged = notify.merge_config(ch_type, body.get("config") or {}, existing.get("config") if existing else None)
    err = notify.validate_config(ch_type, merged)
    if err:
        return 400, {"ok": False, "error": err}
    channel = {"id": ch_id or "test", "type": ch_type, "name": "测试", "config": merged}
    try:
        notify.send_message(channel, notify.test_message(), kind="test", title="通知渠道测试")
    except Exception as e:  # noqa: BLE001
        return 200, {"ok": False, "error": str(e)}
    return 200, {"ok": True}

def detect_tg_clients() -> list[dict]:
    """扫描本机支持 tg:// 协议的桌面客户端（macOS）。"""
    if sys.platform != "darwin":
        return []
    found: dict[str, dict] = {}
    roots = [Path("/Applications"), Path.home() / "Applications"]
    for base in roots:
        if not base.exists():
            continue
        for app in sorted(base.glob("*.app")):
            plist_path = app / "Contents" / "Info.plist"
            if not plist_path.exists():
                continue
            try:
                info = plistlib.loads(plist_path.read_bytes())
            except Exception:  # noqa: BLE001
                continue
            schemes = {
                str(s).lower()
                for ut in (info.get("CFBundleURLTypes") or [])
                for s in (ut.get("CFBundleURLSchemes") or [])
            }
            if "tg" not in schemes:
                continue
            bid = str(info.get("CFBundleIdentifier") or "").strip()
            if not bid or bid in found:
                continue
            name = str(info.get("CFBundleDisplayName") or info.get("CFBundleName") or app.stem).strip()
            found[bid] = {"id": bid, "name": name, "path": str(app)}
    return sorted(found.values(), key=lambda x: (0 if x["name"].lower() == "telegram" else 1, x["name"].lower()))


def to_tg_deeplink(url: str) -> str:
    """将 https://t.me/... 链接转为桌面客户端通用的 tg:// 协议链接。"""
    u = url.strip()
    if u.startswith("tg://"):
        return u
    m = re.match(r"^https?://t\.me/c/(\d+)/(\d+)", u)
    if m:
        return f"tg://privatepost?channel={m.group(1)}&post={m.group(2)}"
    m = re.match(r"^https?://t\.me/([A-Za-z0-9_]+)/(\d+)", u)
    if m:
        return f"tg://resolve?domain={m.group(1)}&post={m.group(2)}"
    m = re.match(r"^https?://t\.me/([A-Za-z0-9_]+)/?$", u)
    if m:
        return f"tg://resolve?domain={m.group(1)}"
    return u


def _telegram_public(cfg: dict) -> dict:
    return {
        "api_id": cfg.get("api_id") or "",
        "has_api_hash": bool(cfg.get("api_hash")),
        "device_model": cfg.get("device_model") or "TGScoop",
        "app_version": cfg.get("app_version") or "1.0.0",
        "tg_client": cfg.get("tg_client") or "",
        "tg_clients": detect_tg_clients(),
    }


def api_open_link(body: dict) -> tuple[int, dict]:
    link = str(body.get("link") or "").strip()
    if not re.match(r"^(https?://t\.me/|tg://)", link):
        return 400, {"ok": False, "error": "仅支持打开 Telegram 消息链接"}
    cfg = load_cfg()
    req_client = body.get("client")
    client_id = str(cfg.get("tg_client") or "" if req_client is None else req_client).strip()
    clients = {c["id"]: c for c in detect_tg_clients()}
    if client_id == "browser":
        if sys.platform == "darwin":
            subprocess.Popen(["open", link], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return 200, {"ok": True, "client": "浏览器", "url": link, "mode": "browser"}
    if client_id:
        if client_id not in clients:
            return 400, {"ok": False, "error": f"未找到指定的客户端：{client_id}"}
        target = to_tg_deeplink(link)
        subprocess.Popen(["open", "-b", client_id, target], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return 200, {"ok": True, "client": clients[client_id]["name"], "url": target}
    if sys.platform == "darwin":
        subprocess.Popen(["open", link], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return 200, {"ok": True, "client": "系统默认", "url": link}
    return 400, {"ok": False, "error": "当前系统不支持服务端拉起客户端"}


def api_save_telegram_config(body: dict) -> tuple[int, dict]:
    cfg = load_cfg()
    raw_id = str(body.get("api_id") or "").strip()
    if raw_id:
        if not raw_id.isdigit() or int(raw_id) <= 0:
            return 400, {"ok": False, "error": "api_id 必须是正整数"}
        cfg["api_id"] = int(raw_id)
    raw_hash = str(body.get("api_hash") or "").strip()
    if raw_hash:
        cfg["api_hash"] = raw_hash
    dev = str(body.get("device_model") or "").strip()
    if dev:
        if dev.lower() == "desktop":
            return 400, {"ok": False, "error": "设备名不能设为 Desktop，否则会与电脑桌面端冲突"}
        cfg["device_model"] = dev
    ver = str(body.get("app_version") or "").strip()
    if ver:
        cfg["app_version"] = ver
    if "tg_client" in body:
        client_id = str(body.get("tg_client") or "").strip()
        if client_id and client_id != "browser":
            valid_ids = {c["id"] for c in detect_tg_clients()}
            if client_id not in valid_ids:
                return 400, {"ok": False, "error": "所选 Telegram 客户端不存在"}
        cfg["tg_client"] = client_id
    save_cfg(cfg)
    invalidate_auth()
    return 200, {
        "ok": True,
        "telegram": _telegram_public(cfg),
    }


def api_telegram_logout() -> tuple[int, dict]:
    cfg = load_cfg()
    try:
        async def run():
            client = watch.make_client(cfg)
            await client.connect()
            try:
                if await client.is_user_authorized():
                    await client.log_out()
            finally:
                await client.disconnect()

        with watch.telegram_lock(timeout=10):
            asyncio.run(run())
    except Exception as e:  # noqa: BLE001
        return 500, {"ok": False, "error": f"退出登录失败：{type(e).__name__}: {e}"}
    invalidate_auth()
    qrman._set(state="idle", user="", error="")
    return 200, {"ok": True}


def api_state() -> dict:
    cfg = load_cfg()
    auth = check_auth()
    db = watch.open_db(cfg)
    meta_keys = [
        "last_auto_scan_at", "last_auto_scan_ok", "last_auto_scan_new", "last_auto_error",
        "last_alert_at", "last_alert_count", "last_alert_result",
        "last_digest_at", "last_digest_result",
    ]
    try:
        last_ok = watch.meta_get(db, "last_ok_at", "")
        last_msgs = watch.meta_get(db, "last_scan_msgs", "")
        groups_total = db.execute("SELECT COUNT(*) FROM groups").fetchone()[0]
        groups_enabled = db.execute("SELECT COUNT(*) FROM groups WHERE enabled=1").fetchone()[0]
        last_cand = db.execute("SELECT MAX(date) FROM candidates").fetchone()[0]
        meta = {k: watch.meta_get(db, k, "") for k in meta_keys}
    finally:
        db.close()
    channels = [notify.public_channel(ch) for ch in ((cfg.get("notify") or {}).get("channels") or [])]
    return {
        "auth": auth,
        "login": qrman.snapshot(),
        "scan": {
            "last_ok_at": int(last_ok) if last_ok else 0,
            "last_msgs": int(last_msgs) if last_msgs else 0,
            "groups_total": groups_total,
            "groups_enabled": groups_enabled,
            "last_candidate": last_cand or 0,
            "login_locked": (ROOT / "data" / "login.lock").exists(),
            "auto_scan_at": int(meta["last_auto_scan_at"] or 0),
            "auto_scan_ok": meta["last_auto_scan_ok"] == "1",
            "auto_scan_new": int(meta["last_auto_scan_new"] or 0),
            "auto_scan_error": meta["last_auto_error"],
        },
        "intent": cfg.get("intent") or {},
        "criteria": CRITERIA.read_text(encoding="utf-8") if CRITERIA.exists() else "",
        "schedule": read_schedule_state(cfg),
        "telegram": _telegram_public(cfg),
        "notify": {
            "channels": channels,
            "types": notify.type_meta(),
            "categories": notify.category_meta(),
            "last_alert_at": int(meta["last_alert_at"] or 0),
            "last_alert_count": int(meta["last_alert_count"] or 0),
            "last_alert_result": _parse_results(meta["last_alert_result"]),
            "last_digest_at": int(meta["last_digest_at"] or 0),
            "last_digest_result": _parse_results(meta["last_digest_result"]),
        },
    }


def api_groups(q: str = "") -> list[dict]:
    db = watch.open_db(load_cfg())
    try:
        rows = db.execute(
            "SELECT chat_id,title,username,enabled,updated_at FROM groups ORDER BY enabled DESC, lower(title)"
        ).fetchall()
    finally:
        db.close()
    out = [
        {"chat_id": r[0], "title": r[1] or str(r[0]), "username": r[2] or "", "enabled": bool(r[3])}
        for r in rows
    ]
    if q:
        ql = q.lower()
        out = [g for g in out if ql in g["title"].lower() or ql in g["username"].lower() or ql in str(g["chat_id"])]
    return out


def api_toggle_group(chat_id: int, enabled: bool) -> dict:
    db = watch.open_db(load_cfg())
    try:
        cur = db.execute(
            "UPDATE groups SET enabled=?, updated_at=? WHERE chat_id=?",
            (1 if enabled else 0, int(time.time()), chat_id),
        )
        db.commit()
        if cur.rowcount == 0:
            return {"ok": False, "error": "群聊不存在，请先同步群聊"}
    finally:
        db.close()
    return {"ok": True, "chat_id": chat_id, "enabled": bool(enabled)}


def api_groups_batch_toggle(body: dict) -> tuple[int, dict]:
    raw_ids = body.get("chat_ids")
    if not isinstance(raw_ids, list) or not raw_ids:
        return 400, {"ok": False, "error": "请先选择要操作的群聊"}
    try:
        chat_ids = list({int(x) for x in raw_ids})
    except (TypeError, ValueError):
        return 400, {"ok": False, "error": "chat_ids 参数无效"}
    enabled = bool(body.get("enabled"))
    db = watch.open_db(load_cfg())
    try:
        placeholders = ",".join("?" for _ in chat_ids)
        cur = db.execute(
            f"UPDATE groups SET enabled=?, updated_at=? WHERE chat_id IN ({placeholders})",
            [1 if enabled else 0, int(time.time()), *chat_ids],
        )
        db.commit()
        return 200, {"ok": True, "updated": cur.rowcount, "enabled": enabled}
    finally:
        db.close()


def api_sync_groups() -> tuple[int, dict]:
    if qrman.snapshot()["state"] in ("starting", "waiting"):
        return 409, {"ok": False, "error": "正在登录中，请等登录完成后同步"}
    cfg = load_cfg()
    db = watch.open_db(cfg)
    try:
        groups = watch.sync_groups(cfg, db)
        total = db.execute("SELECT COUNT(*) FROM groups").fetchone()[0]
        enabled = db.execute("SELECT COUNT(*) FROM groups WHERE enabled=1").fetchone()[0]
        return 200, {"ok": True, "synced": len(groups), "total": total, "enabled": enabled}
    except PermissionError as e:
        invalidate_auth()
        return 401, {"ok": False, "error": str(e), "need_login": True}
    except TimeoutError as e:
        return 409, {"ok": False, "error": str(e)}
    except Exception as e:  # noqa: BLE001
        return 500, {"ok": False, "error": f"{type(e).__name__}: {e}"}
    finally:
        db.close()


def _clean_list(v) -> list[str]:
    if isinstance(v, str):
        parts = v.replace("，", ",").replace("\n", ",").split(",")
    elif isinstance(v, list):
        parts = [str(x) for x in v]
    else:
        parts = []
    out, seen = [], set()
    for x in parts:
        x = x.strip()
        if x and x not in seen:
            seen.add(x)
            out.append(x)
    return out


def api_save_intent(body: dict) -> tuple[int, dict]:
    cfg = load_cfg()
    intent = dict(cfg.get("intent") or {})
    dirs = [d for d in (body.get("directions") or []) if d in ("buy", "sell")]
    if not dirs:
        return 400, {"ok": False, "error": "至少选择一种意向（求购或出售）"}
    products = _clean_list(body.get("product_terms"))
    if not products:
        return 400, {"ok": False, "error": "产品词至少填一个，例如 workbuddy、wb"}
    intent["directions"] = dirs
    intent["product_terms"] = products
    intent["exclude_terms"] = _clean_list(body.get("exclude_terms"))
    intent["note"] = str(body.get("note") or "").strip()
    cfg["intent"] = intent
    save_cfg(cfg)
    write_criteria(intent)
    # 校验生成的正则能编译
    watch.compile_patterns(cfg)
    return 200, {"ok": True, "intent": intent, "criteria": criteria_text(intent)}


def api_hits(limit: int = 50) -> list[dict]:
    db = watch.open_db(load_cfg())
    try:
        rows = db.execute(
            "SELECT id,level,pattern,date,chat_title,chat_username,sender_name,sender_username,text,link "
            "FROM candidates ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    finally:
        db.close()
    return [
        {
            "id": r[0], "level": r[1], "pattern": r[2] or "", "date": r[3], "chat_title": r[4], "chat_username": r[5] or "",
            "sender_name": r[6] or "", "sender_username": r[7] or "", "text": r[8] or "", "link": r[9] or "",
        }
        for r in rows
    ]


def api_hits_delete(body: dict) -> tuple[int, dict]:
    raw_ids = body.get("ids")
    if raw_ids is None and body.get("id") is not None:
        raw_ids = [body.get("id")]
    if not isinstance(raw_ids, list) or not raw_ids:
        return 400, {"ok": False, "error": "请先选择要删除的命中记录"}
    try:
        ids = list({int(x) for x in raw_ids})
    except (TypeError, ValueError):
        return 400, {"ok": False, "error": "ids 参数无效"}
    db = watch.open_db(load_cfg())
    try:
        placeholders = ",".join("?" for _ in ids)
        cur = db.execute(f"DELETE FROM candidates WHERE id IN ({placeholders})", ids)
        db.commit()
        return 200, {"ok": True, "deleted": cur.rowcount}
    finally:
        db.close()


def api_hits_clear(body: dict) -> tuple[int, dict]:
    scope = str(body.get("scope") or "all").strip()
    db = watch.open_db(load_cfg())
    try:
        if scope == "all":
            cur = db.execute("DELETE FROM candidates")
        elif scope == "weak":
            cur = db.execute("DELETE FROM candidates WHERE level='weak'")
        elif scope == "strong":
            cur = db.execute("DELETE FROM candidates WHERE level='strong'")
        elif scope == "before_days":
            try:
                days = int(body.get("days") or 7)
            except (TypeError, ValueError):
                return 400, {"ok": False, "error": "days 参数无效"}
            if days < 1:
                return 400, {"ok": False, "error": "days 必须大于等于 1"}
            cutoff = int(time.time()) - days * 86400
            cur = db.execute("DELETE FROM candidates WHERE COALESCE(NULLIF(date, 0), created_at) < ?", (cutoff,))
        else:
            return 400, {"ok": False, "error": f"不支持的清理范围：{scope}"}
        db.commit()
        return 200, {"ok": True, "deleted": cur.rowcount, "scope": scope}
    finally:
        db.close()


def api_scan() -> tuple[int, dict]:
    if qrman.snapshot()["state"] in ("starting", "waiting"):
        return 409, {"ok": False, "error": "正在登录中，请等登录完成后再扫描"}
    cfg = load_cfg()
    db = watch.open_db(cfg)
    try:
        with watch.telegram_lock(timeout=30):
            ok, new = asyncio.run(watch.do_tick(cfg, db))
        if not ok:
            invalidate_auth()
            return 401, {"ok": False, "error": "Telegram 未登录，请先扫码登录", "need_login": True}
        scanned = db.execute("SELECT chats, msgs FROM scans ORDER BY ts DESC LIMIT 1").fetchone()
        return 200, {"ok": True, "new": len(new), "chats": scanned[0] if scanned else 0, "msgs": scanned[1] if scanned else 0}
    except TimeoutError as e:
        return 409, {"ok": False, "error": str(e)}
    except Exception as e:  # noqa: BLE001
        return 500, {"ok": False, "error": f"{type(e).__name__}: {e}"}
    finally:
        db.close()


HTML = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>WorkBuddy 群聊监听</title>
<style>
:root{--bg:#f6f5f2;--card:#fff;--ink:#1d1d1b;--muted:#77746e;--line:#e4e1da;--accent:#2563eb;--accent-ink:#fff;--ok:#18794e;--warn:#b45309;--bad:#b42318;--soft:#f0eee9}
@media (prefers-color-scheme:dark){:root{--bg:#161616;--card:#1f1f1f;--ink:#ecebe8;--muted:#a3a09a;--line:#323232;--accent:#5b8def;--accent-ink:#0c1220;--ok:#4cc38a;--warn:#f0b35b;--bad:#ff6b5e;--soft:#262626}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.6 -apple-system,BlinkMacSystemFont,"PingFang SC","Hiragino Sans GB","Microsoft YaHei",sans-serif}
.wrap{max-width:920px;margin:0 auto;padding:28px 20px 80px}
header{display:flex;align-items:baseline;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:20px}
h1{font-size:22px;margin:0;font-weight:650;letter-spacing:.01em}
.status{display:flex;gap:8px;flex-wrap:wrap}
.pill{font-size:12.5px;padding:3px 10px;border-radius:99px;border:1px solid var(--line);background:var(--card);color:var(--muted)}
.pill.ok{color:var(--ok);border-color:color-mix(in srgb,var(--ok) 35%,var(--line))}
.pill.bad{color:var(--bad);border-color:color-mix(in srgb,var(--bad) 35%,var(--line))}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:20px;margin:14px 0}
.card h2{font-size:16px;margin:0 0 6px;font-weight:620}
.hint{color:var(--muted);font-size:13.5px;margin:0 0 14px}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap}
button{font:inherit;border:1px solid var(--line);background:var(--card);color:var(--ink);padding:7px 14px;border-radius:8px;cursor:pointer}
button:hover{border-color:var(--muted)}
button.primary{background:var(--accent);border-color:var(--accent);color:var(--accent-ink)}
button:disabled{opacity:.5;cursor:default}
button.small{padding:4px 10px;font-size:13px}
input[type=text],textarea{font:inherit;width:100%;padding:8px 10px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--ink)}
textarea{resize:vertical;min-height:64px}
label.check{display:inline-flex;gap:6px;align-items:center;cursor:pointer;margin-right:16px}
.field{margin-bottom:14px}
.field label.cap{display:block;font-size:13.5px;color:var(--muted);margin-bottom:5px}
.qrbox{display:flex;gap:20px;flex-wrap:wrap;align-items:flex-start;margin-top:12px}
.qrbox img{width:200px;height:200px;border:1px solid var(--line);border-radius:10px;background:#fff;padding:8px;image-rendering:pixelated}
.qr-info{flex:1;min-width:220px;font-size:14px}
.groups-tools{display:flex;gap:10px;align-items:center;margin-bottom:10px;flex-wrap:wrap}
.groups-tools input{flex:1;min-width:160px}
#groupList{max-height:360px;overflow:auto;border:1px solid var(--line);border-radius:9px}
.group{display:flex;gap:10px;align-items:center;padding:8px 12px;border-bottom:1px solid var(--line)}
.group:last-child{border-bottom:0}
.group:hover{background:var(--soft)}
.group .g-title{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.group .g-sub{color:var(--muted);font-size:12px;margin-left:8px}
.group .id{color:var(--muted);font-size:12px;white-space:nowrap}
.hit{padding:12px 0;border-bottom:1px solid var(--line)}
.hit:last-child{border-bottom:0}
.hit-meta{font-size:12.5px;color:var(--muted);display:flex;gap:8px;flex-wrap:wrap;margin-bottom:4px;align-items:center}
.hit-meta .lv{color:var(--warn);font-weight:600}
.hit-text{white-space:pre-wrap;word-break:break-word}
.hit a{color:var(--accent);text-decoration:none;font-size:13px}
.empty{color:var(--muted);padding:14px 0;font-size:14px}
.toast{position:fixed;left:50%;bottom:26px;transform:translateX(-50%);background:#1f1f1f;color:#fff;padding:9px 16px;border-radius:9px;font-size:14px;opacity:0;transition:opacity .2s;pointer-events:none;max-width:90vw}
.toast.show{opacity:.95}
.hidden{display:none!important}
</style>
</head>
<body>
<div class="wrap">
<header>
  <h1>WorkBuddy 群聊监听</h1>
  <div class="status" id="statusPills"></div>
</header>

<section class="card" id="loginCard">
  <h2>Telegram 登录</h2>
  <p class="hint" id="loginHint">读取 Telegram 群聊需要一个已登录的账号。登录只会发生一次，登录状态保存在本机，不会发送到别处。</p>
  <div id="loginActions" class="row">
    <button class="primary" id="btnQr">显示登录二维码</button>
  </div>
  <div class="qrbox hidden" id="qrBox">
    <img id="qrImg" alt="Telegram 登录二维码" src="/api/login/qr.png">
    <div class="qr-info">
      <div id="qrText">打开手机 Telegram，进入 设置 → 设备 → 扫描二维码。</div>
      <div class="hint" style="margin-top:8px">二维码约 30 秒自动刷新，不用手动操作。</div>
      <button class="small" id="btnStop" style="margin-top:8px">收起</button>
    </div>
  </div>
</section>

<section class="card">
  <h2>监听意向</h2>
  <p class="hint">告诉监听程序你想盯哪类消息。保存后立即生效，自动扫描按这里的设置判断。</p>
  <div class="field">
    <label class="cap">意向方向（至少选一个）</label>
    <label class="check"><input type="checkbox" id="dirBuy" value="buy"> 求购（想买、求账号、求带）</label>
    <label class="check"><input type="checkbox" id="dirSell" value="sell"> 出售（出号、转让、出租）</label>
  </div>
  <div class="field">
    <label class="cap" for="products">产品词（逗号分隔，出现这些词才进入初筛）</label>
    <input type="text" id="products" placeholder="workbuddy, work buddy, wb">
  </div>
  <div class="field">
    <label class="cap" for="excludes">排除词（逗号分隔，含这些词的消息不看）</label>
    <input type="text" id="excludes">
  </div>
  <div class="field">
    <label class="cap" for="note">补充说明（给判断程序看的规则，可空）</label>
    <textarea id="note" rows="2"></textarea>
  </div>
  <div class="row">
    <button class="primary" id="btnSaveIntent">保存监听意向</button>
    <span class="hint" id="intentSaved" style="margin:0"></span>
  </div>
</section>

<section class="card">
  <h2>监听的群聊</h2>
  <p class="hint" id="groupsHint">先扫码登录，再点「同步群聊」拉取你加入的群。勾选后才监听，未勾选的群会被跳过。新加入的群默认勾选。</p>
  <div class="groups-tools">
    <button id="btnSyncGroups">同步群聊</button>
    <input type="text" id="groupFilter" placeholder="搜索群名或 @username">
    <span class="hint" id="groupsCount" style="margin:0"></span>
  </div>
  <div id="groupList"><div class="empty">还没有群聊数据。</div></div>
</section>

<section class="card">
  <h2>最近命中</h2>
  <p class="hint">这些是初筛命中的候选消息；是否真的通知由意向规则再判断一次。</p>
  <div class="row" style="margin-bottom:10px">
    <button id="btnScan" class="small">立即扫描一次</button>
    <span class="hint" id="scanResult" style="margin:0"></span>
  </div>
  <div id="hits"><div class="empty">暂无命中。</div></div>
</section>
</div>
<div class="toast" id="toast"></div>

<script>
const $ = s => document.querySelector(s);
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
let toastTimer;
function toast(msg){const t=$("#toast");t.textContent=msg;t.classList.add("show");clearTimeout(toastTimer);toastTimer=setTimeout(()=>t.classList.remove("show"),2600);}
async function api(url, opts){
  const r = await fetch(url, Object.assign({headers:{"Content-Type":"application/json"}}, opts||{}));
  let data = {}; try { data = await r.json(); } catch(e) {}
  if(!r.ok) return {ok:false, status:r.status, ...data};
  return data;
}
function fmtTime(ts){ if(!ts) return ""; const d=new Date(ts*1000); return d.toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit"}); }
let intentLoaded = false;
let groupsCache = [];
let lastQrSeq = -1;
let wasWaiting = false;
let qrDismissed = false;

async function refreshState(){
  const s = await api("/api/state");
  if(!s || !s.scan) return;
  const pills = [];
  const authed = s.auth && s.auth.ok;
  pills.push(`<span class="pill ${authed?"ok":"bad"}">${authed ? "已登录 " + esc(s.auth.user) : "Telegram 未登录"}</span>`);
  if(s.scan.last_ok_at) pills.push(`<span class="pill">上次扫描 ${fmtTime(s.scan.last_ok_at)}</span>`);
  if(s.scan.groups_total) pills.push(`<span class="pill">监听 ${s.scan.groups_enabled} / ${s.scan.groups_total} 个群</span>`);
  $("#statusPills").innerHTML = pills.join("");

  if(authed){
    $("#loginActions").classList.add("hidden");
    $("#qrBox").classList.add("hidden");
    $("#loginHint").textContent = "已登录，可以同步群聊并开始监听。";
  } else {
    $("#loginActions").classList.remove("hidden");
    $("#loginHint").textContent = "读取 Telegram 群聊需要一个已登录的账号。登录只会发生一次，登录状态保存在本机，不会发送到别处。";
  }

  if(!intentLoaded && s.intent){
    intentLoaded = true;
    const it = s.intent;
    $("#dirBuy").checked = (it.directions||["buy","sell"]).includes("buy");
    $("#dirSell").checked = (it.directions||["buy","sell"]).includes("sell");
    $("#products").value = (it.product_terms||[]).join(", ");
    $("#excludes").value = (it.exclude_terms||[]).join(", ");
    $("#note").value = it.note || "";
  }

  handleLogin(s.login);
  if(s.login && s.login.state === "waiting"){
    $("#qrBox").classList.remove("hidden");
  }
}

function handleLogin(login){
  if(!login) return;
  if(login.state === "waiting"){
    if(!qrDismissed){
      $("#qrBox").classList.remove("hidden");
      $("#qrText").textContent = "打开手机 Telegram，进入 设置 → 设备 → 扫描二维码。";
    }
    if(login.seq !== lastQrSeq){
      lastQrSeq = login.seq;
      $("#qrImg").src = "/api/login/qr.png?t=" + login.seq + "-" + Date.now();
    }
    wasWaiting = true;
  } else if(login.state === "authorized"){
    $("#qrBox").classList.add("hidden");
    if(wasWaiting){ wasWaiting = false; toast("Telegram 登录成功"); refreshAll(); }
  } else if(login.state === "error" || login.state === "timeout"){
    $("#qrText").textContent = login.error || "登录失败，请重试。";
  }
}

async function startQr(){
  qrDismissed = false;
  const r = await api("/api/login/qr/start", {method:"POST", body:"{}"});
  handleLogin(r);
  if(r.state === "error") toast(r.error || "启动登录失败");
}
async function stopQr(){
  qrDismissed = true;
  $("#qrBox").classList.add("hidden");
  $("#qrText").textContent = "已收起二维码，可以重新点击显示登录二维码。";
}

async function pollQr(){
  const s = await api("/api/login/status");
  if(s && s.state && s.state !== "idle") handleLogin(s);
  else if(wasWaiting) { /* keep waiting */ }
}

let groupsLoaded = false;
async function loadGroups(){
  const r = await api("/api/groups?q=" + encodeURIComponent($("#groupFilter").value.trim()));
  const list = Array.isArray(r) ? r : [];
  groupsCache = list;
  const shown = list.slice(0, 400);
  if(!shown.length){
    $("#groupList").innerHTML = `<div class="empty">${groupsLoaded ? "没有匹配的群聊。" : "还没有群聊数据，登录后点「同步群聊」。"}</div>`;
  } else {
    $("#groupList").innerHTML = shown.map(g => `
      <label class="group">
        <input type="checkbox" data-id="${g.chat_id}" ${g.enabled ? "checked" : ""}>
        <span class="g-title">${esc(g.title)}${g.username ? `<span class="g-sub">@${esc(g.username)}</span>` : ""}</span>
        <span class="id">${g.chat_id}</span>
      </label>`).join("");
    document.querySelectorAll("#groupList input[type=checkbox]").forEach(el => {
      el.addEventListener("change", async () => {
        const r = await api("/api/groups/toggle", {method:"POST", body: JSON.stringify({chat_id: Number(el.dataset.id), enabled: el.checked})});
        if(r.ok) toast(el.checked ? "已加入监听" : "已取消监听");
        else { el.checked = !el.checked; toast(r.error || "保存失败"); }
        refreshState();
      });
    });
  }
  const on = list.filter(g => g.enabled).length;
  if($("#groupFilter").value.trim()) $("#groupsCount").textContent = `匹配 ${list.length} 个`;
  else $("#groupsCount").textContent = list.length ? `${on} / ${list.length} 个群已勾选` : "";
  if(list.length) groupsLoaded = true;
}

async function syncGroups(){
  const btn = $("#btnSyncGroups");
  btn.disabled = true; btn.textContent = "同步中…";
  const r = await api("/api/groups/sync", {method:"POST", body:"{}"});
  btn.disabled = false; btn.textContent = "同步群聊";
  if(r.ok){
    groupsLoaded = true;
    toast(`已同步 ${r.total} 个群，其中 ${r.enabled} 个正在监听`);
    await loadGroups(); await refreshState();
  } else {
    toast(r.error || "同步失败");
    if(r.need_login) await refreshState();
  }
}

async function saveIntent(){
  const dirs = [];
  if($("#dirBuy").checked) dirs.push("buy");
  if($("#dirSell").checked) dirs.push("sell");
  const body = {
    directions: dirs,
    product_terms: $("#products").value,
    exclude_terms: $("#excludes").value,
    note: $("#note").value
  };
  const r = await api("/api/intent", {method:"POST", body: JSON.stringify(body)});
  if(r.ok){
    $("#products").value = (r.intent.product_terms||[]).join(", ");
    $("#excludes").value = (r.intent.exclude_terms||[]).join(", ");
    $("#intentSaved").textContent = "已保存 " + new Date().toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit"});
    toast("监听意向已保存");
  } else {
    toast(r.error || "保存失败");
  }
}

async function loadHits(){
  const hits = await api("/api/hits?limit=50");
  if(!Array.isArray(hits) || !hits.length){
    $("#hits").innerHTML = `<div class="empty">暂无命中。登录并开始扫描后，这里会列出候选消息。</div>`;
    return;
  }
  $("#hits").innerHTML = hits.map(h => {
    const who = h.sender_name + (h.sender_username ? (h.sender_name ? " (@" + h.sender_username + ")" : "@" + h.sender_username) : "");
    return `<div class="hit">
      <div class="hit-meta">
        <span class="lv">${h.level === "strong" ? "强命中" : "弱命中"}</span>
        <span>${fmtTime(h.date)}</span>
        <span>${esc(h.chat_title)}</span>
        ${who ? `<span>${esc(who)}</span>` : ""}
        ${h.link ? `<a href="${esc(h.link)}" target="_blank" rel="noopener">查看原消息</a>` : ""}
      </div>
      <div class="hit-text">${esc(h.text)}</div>
    </div>`;
  }).join("");
}

async function scanNow(){
  const btn = $("#btnScan");
  btn.disabled = true; btn.textContent = "扫描中…";
  $("#scanResult").textContent = "";
  const r = await api("/api/scan", {method:"POST", body:"{}"});
  btn.disabled = false; btn.textContent = "立即扫描一次";
  if(r.ok){
    $("#scanResult").textContent = `扫描 ${r.chats} 个群、${r.msgs} 条新消息，新增候选 ${r.new} 条`;
    await refreshAll();
  } else {
    $("#scanResult").textContent = r.error || "扫描失败";
    if(r.need_login) await refreshState();
  }
}

async function refreshAll(){
  await refreshState();
  await loadGroups();
  await loadHits();
}

$("#btnQr").addEventListener("click", startQr);
$("#btnStop").addEventListener("click", stopQr);
$("#btnSyncGroups").addEventListener("click", syncGroups);
$("#btnSaveIntent").addEventListener("click", saveIntent);
$("#btnScan").addEventListener("click", scanNow);
let filterTimer;
$("#groupFilter").addEventListener("input", () => { clearTimeout(filterTimer); filterTimer = setTimeout(loadGroups, 200); });

refreshAll();
setInterval(pollQr, 2000);
setInterval(refreshState, 10000);
setInterval(loadHits, 20000);
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # quieter log
        return

    def _send(self, status: int, body: bytes, ctype: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status: int, obj) -> None:
        self._send(status, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def _body(self) -> dict:
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if n <= 0:
                return {}
            return json.loads(self.rfile.read(n).decode("utf-8")) or {}
        except Exception:  # noqa: BLE001
            return {}

    def do_GET(self) -> None:  # noqa: N802
        u = urlparse(self.path)
        path = u.path
        try:
            if path == "/" or path == "/index.html":
                if WEB_INDEX.exists():
                    self._send(200, WEB_INDEX.read_bytes(), "text/html; charset=utf-8")
                else:
                    self._send(200, HTML.encode("utf-8"), "text/html; charset=utf-8")
            elif path == "/api/state":
                self._json(200, api_state())
            elif path == "/api/login/status":
                self._json(200, qrman.snapshot())
            elif path == "/api/login/qr.png":
                if QR_PNG.exists():
                    self._send(200, QR_PNG.read_bytes(), "image/png")
                else:
                    self._json(404, {"ok": False, "error": "no qr yet"})
            elif path == "/api/groups":
                from urllib.parse import parse_qs
                q = (parse_qs(u.query).get("q") or [""])[0]
                self._json(200, api_groups(q))
            elif path == "/api/hits":
                from urllib.parse import parse_qs
                try:
                    limit = int((parse_qs(u.query).get("limit") or ["50"])[0])
                except ValueError:
                    limit = 50
                self._json(200, api_hits(max(1, min(limit, 200))))
            else:
                self._json(404, {"ok": False, "error": "not found"})
        except Exception as e:  # noqa: BLE001
            self._json(500, {"ok": False, "error": f"{type(e).__name__}: {e}"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        body = self._body()
        try:
            if path == "/api/login/qr/start":
                self._json(200, qrman.start())
            elif path == "/api/login/password":
                res = qrman.submit_password(str(body.get("password") or ""))
                self._json(200 if res.get("ok") else 400, res)
            elif path == "/api/telegram/config":
                status, res = api_save_telegram_config(body)
                self._json(status, res)
            elif path == "/api/telegram/logout":
                status, res = api_telegram_logout()
                self._json(status, res)
            elif path == "/api/groups/sync":
                status, res = api_sync_groups()
                self._json(status, res)
            elif path == "/api/groups/toggle":
                try:
                    cid = int(body.get("chat_id"))
                except (TypeError, ValueError):
                    self._json(400, {"ok": False, "error": "chat_id 无效"})
                    return
                res = api_toggle_group(cid, bool(body.get("enabled")))
                self._json(200 if res.get("ok") else 404, res)
            elif path == "/api/groups/batch-toggle":
                status, res = api_groups_batch_toggle(body)
                self._json(status, res)
            elif path == "/api/hits/delete":
                status, res = api_hits_delete(body)
                self._json(status, res)
            elif path == "/api/hits/clear":
                status, res = api_hits_clear(body)
                self._json(status, res)
            elif path == "/api/intent":
                status, res = api_save_intent(body)
                self._json(status, res)
            elif path == "/api/schedule":
                status, res = api_save_schedule(body)
                self._json(status, res)
            elif path == "/api/scan":
                status, res = api_scan()
                self._json(status, res)
            elif path == "/api/open-link":
                status, res = api_open_link(body)
                self._json(status, res)
            elif path == "/api/channels/save":
                status, res = api_save_channel(body)
                self._json(status, res)
            elif path == "/api/channels/delete":
                status, res = api_delete_channel(body)
                self._json(status, res)
            elif path == "/api/channels/test":
                status, res = api_test_channel(body)
                self._json(status, res)
            else:
                self._json(404, {"ok": False, "error": "not found"})
        except Exception as e:  # noqa: BLE001
            self._json(500, {"ok": False, "error": f"{type(e).__name__}: {e}"})


def main() -> None:
    (ROOT / "data").mkdir(parents=True, exist_ok=True)
    cfg = load_cfg()
    if cfg.get("intent") and not CRITERIA.exists():
        write_criteria(cfg["intent"])
    reset_scheduler_times(cfg)
    threading.Thread(target=scheduler_loop, args=(SCHED_STOP,), daemon=True, name="tgscoop-scheduler").start()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"tgscoop UI: http://{HOST}:{PORT}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()

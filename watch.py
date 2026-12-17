#!/usr/bin/env python3
"""TGScoop：Telegram 群聊意向监听。

子命令：
  login --phone +86...   手机号登录（交互输入验证码/两步密码）
  login-qr               扫码登录（打印 tg://login 链接）
  status                 检查会话是否有效
  tick                   扫描增量消息，输出本次新增候选（定时扫描用）
  digest [--hours 24]    汇总最近 N 小时的候选与扫描状态
"""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import os
import re
import sqlite3
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from telethon import TelegramClient
from telethon.errors import FloodWaitError, SessionPasswordNeededError

ROOT = Path(__file__).resolve().parent
CST = timezone(timedelta(hours=8))
NO_NEW = "NO_NEW_CANDIDATES"
AUTH_REQUIRED = "WATCHER_AUTH_REQUIRED: Telegram 会话未登录，请在项目目录运行 login 或 login-qr。"
TELEGRAM_LOCK = ROOT / "data" / "telegram.lock"


@contextmanager
def telegram_lock(timeout: float | None = None):
    """串行化 Telegram session 访问；同一 session 不能被两个 client 同时打开。

    timeout=None 一直等；给了秒数就限时等待，超时抛 TimeoutError。
    """
    TELEGRAM_LOCK.parent.mkdir(parents=True, exist_ok=True)
    fh = open(TELEGRAM_LOCK, "a+")
    deadline = None if timeout is None else time.monotonic() + timeout
    try:
        while True:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError("Telegram 会话正被另一个操作占用，请稍后再试")
                time.sleep(0.2)
        yield
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        fh.close()


def load_cfg() -> dict:
    with open(ROOT / "config.json", encoding="utf-8") as f:
        return json.load(f)


def log(msg: str) -> None:
    line = f"{datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')} {msg}\n"
    with open(ROOT / "data" / "tick.log", "a", encoding="utf-8") as f:
        f.write(line)


def open_db(cfg: dict) -> sqlite3.Connection:
    path = ROOT / cfg["db"]
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    if db.execute("PRAGMA journal_mode").fetchone()[0].lower() != "wal":
        db.execute("PRAGMA journal_mode=WAL")
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS chats (
            chat_id INTEGER PRIMARY KEY,
            title TEXT,
            username TEXT,
            last_id INTEGER DEFAULT 0,
            updated_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS seen (
            chat_id INTEGER, msg_id INTEGER, ts INTEGER,
            PRIMARY KEY (chat_id, msg_id)
        );
        CREATE TABLE IF NOT EXISTS candidates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            level TEXT, pattern TEXT,
            chat_id INTEGER, chat_title TEXT, chat_username TEXT,
            msg_id INTEGER, sender_name TEXT, sender_username TEXT,
            date INTEGER, text TEXT, link TEXT,
            created_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS scans (
            ts INTEGER, chats INTEGER, msgs INTEGER, candidates INTEGER
        );
        CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS groups (
            chat_id INTEGER PRIMARY KEY,
            title TEXT,
            username TEXT,
            enabled INTEGER DEFAULT 1,
            updated_at INTEGER
        );
        """
    )
    # 只在首次迁移时写库；每次开库都写会让并发请求互相锁住。
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version < 1:
        for cid, t, u in db.execute("SELECT chat_id, title, username FROM chats").fetchall():
            db.execute(
                "INSERT OR IGNORE INTO groups(chat_id,title,username,enabled,updated_at) VALUES(?,?,?,1,?)",
                (cid, t, u, int(time.time())),
            )
        db.execute("PRAGMA user_version = 1")
        db.commit()
    return db


def meta_get(db, key: str, default: str = "") -> str:
    row = db.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
    return row[0] if row else default


def meta_set(db, key: str, value: str) -> None:
    db.execute("INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (key, value))


def upsert_group(db: sqlite3.Connection, chat_id: int, title: str, username: str | None, now: int) -> None:
    """写入或更新群聊信息，保留已有的 enabled 启用状态。"""
    db.execute(
        """
        INSERT INTO groups(chat_id, title, username, enabled, updated_at)
        VALUES(?, ?, ?, 1, ?)
        ON CONFLICT(chat_id) DO UPDATE SET
            title=excluded.title,
            username=excluded.username,
            updated_at=excluded.updated_at
        """,
        (chat_id, title, username, now),
    )


def make_client(cfg: dict) -> TelegramClient:
    return TelegramClient(
        str(ROOT / cfg["session"]),
        cfg["api_id"],
        cfg["api_hash"],
        device_model=cfg.get("device_model", "TGScoop"),
        system_version=cfg.get("system_version", "macOS"),
        app_version=cfg.get("app_version", "1.0.0"),
        lang_code=cfg.get("lang_code", "zh"),
        system_lang_code=cfg.get("system_lang_code", "zh-hans"),
    )


ACCOUNT_TERMS = (
    r"账号|账户|号子|成品号|成品|json|会员号|老号|新号|独享号|白号|"
    r"会员|额度|订阅|token|account|plus|pro|号|渠道|号商|货"
)

# 高置信求购词：几乎只出现在求购/找购买渠道语境
BUY_EXPLICIT_TERMS = (
    r"求购|收购|急收|高价收|大量收|长期收|收点|收个|收几个|收批|收一批|收号|"
    r"买号|买个|买几个|买点|想买|想收|想入|要买|要收|急需|"
    r"求个|求一个|求几个|求带|求渠道|找渠道|"
    r"哪里买|在哪买|去哪买|哪儿买|哪有卖|哪里有卖|哪里有号|怎么买|咋买|如何买|如何购买|怎么购买|"
    r"谁卖|谁出|谁在出|谁有卖|有人出|有人卖|有出的吗|有卖的吗|还出吗|还有号吗|有号吗|有货吗|"
    r"蹲一个|蹲个|等一个|求推荐[^\n]{0,6}号商|找[^\n]{0,6}号商|有没有[^\n]{0,6}号商|"
    r"wtb|want\s+to\s+buy|anyone\s+selling|where\s+to\s+buy"
)

# 需搭配交易标的词（ACCOUNT_TERMS）且排除普通讨论后才算求购的弱意向词
BUY_SOFT_TERMS = (
    r"(?<!不要)(?<!只要)(?<!快要)要|"
    r"(?<!收不到)(?<!收到)(?<!查收)(?<!接收)(?<!回收)收(?![不到])|"
    r"求(?!问|助|教|教程|脚本|方法|大佬|指教|科普|解释|证)|"
    r"买|想(?!问|知道|不通)|需要|缺|蹲|找|有没有|谁有|有吗|哪里有|哪有|还有吗|来个"
)

# 高置信出售词
SELL_EXPLICIT_TERMS = (
    r"出售|转让|甩卖|清仓|代购|代充|代开|代注册|出租|零售|批发|现货|有货|"
    r"大量出|批量出|长期出|低价出|稳定出|秒发出"
)
SELL_TERMS = SELL_EXPLICIT_TERMS + r"|出|卖|转|租|甩"

# 常见非交易讨论/使用求助/技术交流干扰词（仅用于过滤弱/模糊表达，不拦截高置信求购词）
NOISE_DISCUSSION_RE = re.compile(
    r"对齐|指纹|申诉|解封|封号|被封|报错|教程|怎么用|怎么登|怎么注册|如何注册|"
    r"自己注册|临时注册|验证码|收不到|怎么配置|怎么部署|怎么跑|能用吗|好用吗|怎么样|"
    r"香啊|薅死|多少积分|有多少积分|多少额度|怎么领|白嫖|免费",
    re.IGNORECASE | re.UNICODE,
)


def _term_re(term: str) -> str:
    t = term.strip()
    if not t:
        return ""
    if " " in t:
        parts = [re.escape(p) for p in t.split() if p]
        e = r"[\s_-]*".join(parts)
    else:
        e = re.escape(t)
    if re.match(r"[A-Za-z0-9]", t):
        e = r"(?<![A-Za-z0-9])" + e
    if re.search(r"[A-Za-z0-9]$", t):
        e = e + r"(?![A-Za-z0-9])"
    return e


def _product_regex(intent: dict) -> str:
    products = [p for p in (intent.get("product_terms") or []) if str(p).strip()]
    if not products:
        products = ["workbuddy", "work buddy", "wb"]
    return "(?:" + "|".join(x for x in (_term_re(p) for p in products) if x) + ")"


def patterns_from_intent(intent: dict) -> dict:
    prod = _product_regex(intent)
    acct = "(?:" + ACCOUNT_TERMS + ")"
    directions = set(intent.get("directions") or ["buy"])

    strong: list[str] = []
    weak: list[str] = []
    buy_explicit_pats: list[str] = []
    buy_soft_pats: list[str] = []
    sell_pats: list[str] = []
    dir_excludes: list[str] = []

    if "buy" in directions:
        be = "(?:" + BUY_EXPLICIT_TERMS + ")"
        bs = "(?:" + BUY_SOFT_TERMS + ")"
        buy_explicit_pats = [
            be + r"[\s\S]{0,40}" + prod,
            prod + r"[\s\S]{0,40}" + be,
        ]
        # 软求购词必须同时出现交易标的词与产品词（避免“有没有对齐指纹”、“我有个号登wb”误报）
        buy_soft_pats = [
            bs + r"[^\n]{0,16}" + acct + r"[\s\S]{0,30}" + prod,
            bs + r"[^\n]{0,16}" + prod + r"[\s\S]{0,20}" + acct,
            prod + r"[^\n]{0,16}" + acct + r"[^\n]{0,16}" + bs,
            prod + r"[^\n]{0,16}" + bs + r"[^\n]{0,16}" + acct,
        ]
        strong += buy_explicit_pats + buy_soft_pats
        weak += [
            be + r"[\s\S]{41,160}" + prod,
            prod + r"[\s\S]{41,160}" + be,
        ]

    if "sell" in directions:
        se = "(?:" + SELL_TERMS + ")"
        sell_pats = [
            se + r"[\s\S]{0,30}" + prod,
            prod + r"[\s\S]{0,30}" + se,
        ]
        strong += sell_pats

    # 只关注求购时，排除典型卖家出售/广告消息（但保留明确买家疑问词）
    if "buy" in directions and "sell" not in directions:
        dir_excludes = [
            r"(?:^|[\s,，。!！\d])(?:大量|批量|长期|低价|现货|独享|成品|优质|一手|稳定|秒发|全网|今天|今日)?(?:出售|转让|甩卖|甩|清仓|代购|代充|代开|代注册|出租|零售|批发|出)(?:\s*(?:\d+|一批|大量|各种|各类|全新|独享|成品|86|国际版?|国内版?|pro|plus|json|块|元|r|u|个))*\s*" + prod,
            prod + r"[^\n]{0,30}(?:可走担保|走担保|库存充足|还剩\s*\d+|有需要的来|需要的来|需要的私|需要的dd|需要私|带价私|接下游|\d+(?:\.\d+)?\s*(?:元|块|r|rmb|u|usdt)\s*(?:出|卖|一个))",
            r"(?:^|[\s,，。!！])(?:出|卖)\s*" + prod + r"(?:$|[\s,，。!！])",
        ]
    elif "sell" in directions and "buy" not in directions:
        be = "(?:" + BUY_EXPLICIT_TERMS + ")"
        dir_excludes = [
            be + r"[\s\S]{0,40}" + prod,
            prod + r"[\s\S]{0,40}" + be,
        ]

    excludes = [re.escape(str(x).strip()) for x in (intent.get("exclude_terms") or []) if str(x).strip()]
    legacy = list(intent.get("extra_exclude_regex") or [])
    return {
        "strong": strong,
        "weak": weak,
        "exclude": excludes + legacy,
        "dir_exclude": dir_excludes,
        "buy_explicit": buy_explicit_pats,
        "buy_soft": buy_soft_pats,
        "sell": sell_pats,
        "directions": sorted(directions),
    }


def compile_patterns(cfg: dict) -> dict:
    raw = cfg.get("patterns", {})
    if cfg.get("intent"):
        raw = patterns_from_intent(cfg["intent"])
    flags = re.IGNORECASE | re.UNICODE
    compiled: dict = {}
    for k in ("strong", "weak", "exclude", "dir_exclude", "buy_explicit", "buy_soft", "sell"):
        compiled[k] = [re.compile(p, flags) for p in raw.get(k, [])]
    compiled["directions"] = raw.get("directions") or []
    return compiled


def classify(text: str, pats: dict) -> tuple[str, str] | None:
    for p in pats.get("exclude", []):
        if p.search(text):
            return None

    dirs = set(pats.get("directions") or [])
    buy_explicit = pats.get("buy_explicit") or []
    buy_soft = pats.get("buy_soft") or []
    dir_exclude = pats.get("dir_exclude") or []

    # 若使用 intent 编译的精细规则
    if buy_explicit or buy_soft or pats.get("sell"):
        # 1. 高置信求购优先（不被普通讨论词或含“出”字误杀，如“号被封了，急收一个wb”、“谁出wb”）
        for p in buy_explicit:
            if p.search(text):
                return "strong", p.pattern

        # 2. 方向互斥排除（如只监听求购时排除卖家出售广告）
        for p in dir_exclude:
            if p.search(text):
                return None

        # 3. 软求购（需搭配标的词，且不能是普通技术/使用讨论）
        if buy_soft and not NOISE_DISCUSSION_RE.search(text):
            for p in buy_soft:
                if p.search(text):
                    return "strong", p.pattern

        # 4. 出售规则（仅当启用了 sell 方向时）
        if "sell" in dirs:
            for p in pats.get("sell", []):
                if p.search(text):
                    return "strong", p.pattern

        # 5. 弱匹配（长距离高置信求购）
        for p in pats.get("weak", []):
            if p.search(text) and not any(d.search(text) for d in dir_exclude):
                return "weak", p.pattern
        return None

    # 兼容旧版直接配置 patterns 的逻辑
    for p in pats.get("strong", []):
        if p.search(text):
            return "strong", p.pattern
    for p in pats.get("weak", []):
        if p.search(text):
            return "weak", p.pattern
    return None


def chat_allowed(cfg: dict, chat_id: int, title: str) -> bool:
    include = cfg.get("include_chats") or []
    exclude = cfg.get("exclude_chats") or []
    if include and chat_id not in include and title not in include:
        return False
    if chat_id in exclude or title in exclude:
        return False
    return True


def msg_link(chat_id: int, username: str | None, msg_id: int) -> str:
    if username:
        return f"https://t.me/{username}/{msg_id}"
    s = str(chat_id)
    if s.startswith("-100"):
        return f"https://t.me/c/{s[4:]}/{msg_id}"
    return ""


def fmt_time(ts: int) -> str:
    return datetime.fromtimestamp(ts, CST).strftime("%m-%d %H:%M")


def one_line(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def fmt_candidate_line(c: dict, max_text: int) -> str:
    sender = c["sender_name"] or ""
    if c["sender_username"]:
        sender = f"{sender}(@{c['sender_username']})" if sender else f"@{c['sender_username']}"
    parts = [
        f"[{c['level']}]",
        fmt_time(c["date"]),
        c["chat_title"],
        sender,
        one_line(c["text"])[:max_text],
        c["link"],
    ]
    return " | ".join(parts)


async def do_tick(cfg: dict, db: sqlite3.Connection) -> tuple[bool, list[dict]]:
    pats = compile_patterns(cfg)
    limit = int(cfg.get("per_chat_limit", 300))
    now = int(time.time())
    new_candidates: list[dict] = []
    client = make_client(cfg)
    await client.connect()
    try:
        if not await client.is_user_authorized():
            return False, []
        chats_scanned = 0
        msgs_scanned = 0
        async for d in client.iter_dialogs():
            ent = d.entity
            if not d.is_group or getattr(ent, "bot", False) or getattr(ent, "deleted", False):
                continue
            chat_id = d.id
            title = d.name or str(chat_id)
            username = getattr(ent, "username", None)
            upsert_group(db, chat_id, title, username, now)
            g = db.execute("SELECT enabled FROM groups WHERE chat_id=?", (chat_id,)).fetchone()
            if g is not None and not g[0]:
                continue
            if not chat_allowed(cfg, chat_id, title):
                continue
            chats_scanned += 1
            latest_id = d.message.id if d.message else 0
            row = db.execute("SELECT last_id FROM chats WHERE chat_id=?", (chat_id,)).fetchone()
            msgs = []
            if row is None:
                backfill_h = float(cfg.get("first_run_backfill_hours", 0) or 0)
                if backfill_h > 0:
                    cutoff = datetime.now(timezone.utc) - timedelta(hours=backfill_h)
                    async for m in client.iter_messages(ent, offset_date=cutoff, limit=limit, reverse=True):
                        msgs.append(m)
                last_id = max([latest_id] + [m.id for m in msgs])
                db.execute(
                    "INSERT INTO chats(chat_id,title,username,last_id,updated_at) VALUES(?,?,?,?,?)",
                    (chat_id, title, username, last_id, now),
                )
            else:
                last_id = row[0]
                if latest_id > last_id:
                    try:
                        async for m in client.iter_messages(ent, min_id=last_id, limit=limit, reverse=True):
                            msgs.append(m)
                    except FloodWaitError as e:
                        wait = int(getattr(e, "seconds", 0) or 0)
                        log(f"floodwait chat={chat_id} wait={wait}s")
                        if wait > 60:
                            raise
                        await asyncio.sleep(wait + 1)
                        msgs = []
                        for m in await client.get_messages(ent, min_id=last_id, limit=limit):
                            msgs.append(m)
                        msgs.sort(key=lambda m: m.id)
                    if msgs:
                        last_id = max(last_id, max(m.id for m in msgs))
                db.execute(
                    "UPDATE chats SET title=?, username=?, last_id=?, updated_at=? WHERE chat_id=?",
                    (title, username, max(last_id, latest_id), now, chat_id),
                )
            for m in msgs:
                if m.out or m.action is not None:
                    continue
                text = (m.message or "").strip()
                if not text:
                    continue
                msgs_scanned += 1
                db.execute("INSERT OR IGNORE INTO seen(chat_id,msg_id,ts) VALUES(?,?,?)", (chat_id, m.id, now))
                hit = classify(text, pats)
                if not hit:
                    continue
                level, pattern = hit
                sender_name, sender_username = "", ""
                try:
                    sender = await m.get_sender()
                except Exception:
                    sender = None
                if sender is not None:
                    sender_name = getattr(sender, "title", None) or " ".join(
                        x for x in [getattr(sender, "first_name", None), getattr(sender, "last_name", None)] if x
                    )
                    sender_username = getattr(sender, "username", None) or ""
                ts = int(m.date.timestamp()) if m.date else now
                c = {
                    "level": level,
                    "chat_id": chat_id,
                    "chat_title": title,
                    "chat_username": username or "",
                    "msg_id": m.id,
                    "sender_name": sender_name,
                    "sender_username": sender_username,
                    "date": ts,
                    "text": text,
                    "link": msg_link(chat_id, username, m.id),
                    "pattern": pattern,
                }
                cur = db.execute(
                    """INSERT INTO candidates(level,pattern,chat_id,chat_title,chat_username,msg_id,
                       sender_name,sender_username,date,text,link,created_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        level, pattern, chat_id, title, username or "", m.id,
                        sender_name, sender_username, ts, text, c["link"], now,
                    ),
                )
                if cur.rowcount:
                    c["id"] = cur.lastrowid
                    new_candidates.append(c)
        db.execute("INSERT INTO scans(ts,chats,msgs,candidates) VALUES(?,?,?,?)",
                   (now, chats_scanned, msgs_scanned, len(new_candidates)))
        meta_set(db, "last_ok_at", str(now))
        meta_set(db, "last_scan_msgs", str(msgs_scanned))
        meta_set(db, "last_scan_chats", str(chats_scanned))
        db.commit()
        log(f"tick ok chats={chats_scanned} msgs={msgs_scanned} candidates={len(new_candidates)}")
        return True, new_candidates
    finally:
        await client.disconnect()


def cmd_tick(cfg: dict, db: sqlite3.Connection) -> int:
    prev_output = meta_get(db, "last_monitor_output", NO_NEW)
    if (ROOT / "data" / "login.lock").exists():
        # 网页端二维码登录进行中，避免与登录客户端争用同一 session
        print(prev_output)
        return 0
    try:
        with telegram_lock(timeout=15):
            auth_ok, new = asyncio.run(do_tick(cfg, db))
    except TimeoutError:
        print(prev_output)
        return 0
    except Exception as exc:  # noqa: BLE001
        log(f"tick error: {type(exc).__name__}: {exc}")
        # 临时错误沿用上次输出，避免 5 分钟一次吵醒 agent；日志里有记录。
        print(prev_output)
        return 0
    if not auth_ok:
        out = AUTH_REQUIRED
    elif not new:
        out = NO_NEW
    else:
        max_text = int(cfg.get("max_monitor_text", 400))
        lines = [fmt_candidate_line(c, max_text) for c in sorted(new, key=lambda c: (c["date"], c["msg_id"]))]
        out = "\n".join(lines[:60])
    meta_set(db, "last_monitor_output", out)
    db.commit()
    print(out)
    return 0


def intent_label(cfg: dict | None = None) -> str:
    terms = [str(x).strip() for x in ((cfg or {}).get("intent") or {}).get("product_terms") or [] if str(x).strip()]
    if not terms:
        return "群聊意向"
    return f"{terms[0]} 意向" if len(terms) == 1 else f"{terms[0]} 等意向"


def build_digest(db: sqlite3.Connection, hours: float = 24, cfg: dict | None = None) -> str:
    if cfg is None:
        try:
            cfg = load_cfg()
        except Exception:  # noqa: BLE001
            cfg = {}
    label = intent_label(cfg)
    now = int(time.time())
    cutoff = now - int(hours * 3600)
    rows = db.execute(
        "SELECT level,date,chat_title,sender_name,sender_username,text,link FROM candidates WHERE date>=? ORDER BY date",
        (cutoff,),
    ).fetchall()
    strong = sum(1 for r in rows if r[0] == "strong")
    weak = len(rows) - strong
    scans = db.execute("SELECT COALESCE(SUM(msgs),0), COALESCE(SUM(chats),0), COUNT(*) FROM scans WHERE ts>=?",
                       (cutoff,)).fetchone()
    last_ok = meta_get(db, "last_ok_at", "")
    chats_total = db.execute("SELECT COUNT(*) FROM chats").fetchone()[0]
    head = f"【{label} · 近 {int(hours)} 小时】"
    lines = [head]
    lines.append(f"监听群组 {chats_total} 个，期间扫描新消息 {scans[0]} 条，命中候选 {len(rows)} 条（强 {strong} / 弱 {weak}）。")
    if last_ok:
        lines.append(f"最后成功扫描：{datetime.fromtimestamp(int(last_ok), CST).strftime('%Y-%m-%d %H:%M')}")
    else:
        lines.append("尚未成功扫描过：Telegram 会话可能还没登录。")
    if not rows:
        lines.append("这段时间没有发现新的相关意向消息。")
    else:
        lines.append("")
        for i, (level, date, title, sname, suser, text, link) in enumerate(rows[:30], 1):
            lv = "强" if level == "strong" else "弱"
            who = sname or ""
            if suser:
                who = f"{who}(@{suser})" if who else f"@{suser}"
            lines.append(f"{i}. [{lv}] {fmt_time(date)} {title} {who}")
            lines.append(f"   {one_line(text)[:300]}")
            if link:
                lines.append(f"   {link}")
        if len(rows) > 30:
            lines.append(f"...另有 {len(rows) - 30} 条，见 data/state.db")
    return "\n".join(lines)


def cmd_digest(cfg: dict, db: sqlite3.Connection, hours: float) -> int:
    print(build_digest(db, hours, cfg))
    return 0


async def _login(cfg: dict, phone: str | None, qr: bool) -> int:
    client = make_client(cfg)
    await client.connect()
    if await client.is_user_authorized():
        me = await client.get_me()
        print(f"已登录：{me.first_name or ''} @{me.username or ''} (id={me.id})")
        await client.disconnect()
        return 0
    if qr:
        q = await client.qr_login()
        print("请用 Telegram 手机端扫描以下链接（打开即跳转授权）：")
        print(q.url)
        try:
            await asyncio.wait_for(q.wait(), timeout=180)
        except asyncio.TimeoutError:
            print("二维码超时，请重新运行 login-qr")
            await client.disconnect()
            return 1
        me = await client.get_me()
        print(f"登录成功：{me.first_name or ''} @{me.username or ''} (id={me.id})")
        await client.disconnect()
        return 0
    await client.send_code_request(phone)
    code = input("输入 Telegram 验证码：").strip()
    try:
        await client.sign_in(phone, code)
    except SessionPasswordNeededError:
        pw = input("输入两步验证密码：").strip()
        await client.sign_in(password=pw)
    me = await client.get_me()
    print(f"登录成功：{me.first_name or ''} @{me.username or ''} (id={me.id})")
    await client.disconnect()
    return 0


def sync_groups(cfg: dict, db: sqlite3.Connection) -> list[dict]:
    """拉取账号所在全部群聊并写入 groups 表（不改变已有启用状态）。"""
    async def _sync():
        client = make_client(cfg)
        await client.connect()
        try:
            if not await client.is_user_authorized():
                return None
            now = int(time.time())
            out = []
            async for d in client.iter_dialogs():
                ent = d.entity
                if not d.is_group or getattr(ent, "bot", False) or getattr(ent, "deleted", False):
                    continue
                upsert_group(db, d.id, d.name or str(d.id), getattr(ent, "username", None), now)
                out.append({"chat_id": d.id, "title": d.name or str(d.id), "username": getattr(ent, "username", None) or ""})
            db.commit()
            return out
        finally:
            await client.disconnect()

    with telegram_lock(timeout=30):
        res = asyncio.run(_sync())
    if res is None:
        raise PermissionError("Telegram 未登录，无法同步群聊")
    return res


def cmd_status(cfg: dict) -> int:
    async def run():
        client = make_client(cfg)
        await client.connect()
        ok = await client.is_user_authorized()
        me = await client.get_me() if ok else None
        await client.disconnect()
        return ok, me

    with telegram_lock(timeout=30):
        ok, me = asyncio.run(run())
    if ok:
        print(f"authorized: yes ({me.first_name or ''} @{me.username or ''} id={me.id})")
        return 0
    print("authorized: no")
    return 1


def main() -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_login = sub.add_parser("login")
    p_login.add_argument("--phone")
    sub.add_parser("login-qr")
    sub.add_parser("status")
    sub.add_parser("tick")
    p_dig = sub.add_parser("digest")
    p_dig.add_argument("--hours", type=float, default=24)
    args = ap.parse_args()
    cfg = load_cfg()
    if args.cmd == "login":
        phone = args.phone or input("输入手机号（带国家码，如 +86...）：").strip()
        return asyncio.run(_login(cfg, phone, qr=False))
    if args.cmd == "login-qr":
        return asyncio.run(_login(cfg, None, qr=True))
    if args.cmd == "status":
        return cmd_status(cfg)
    db = open_db(cfg)
    try:
        if args.cmd == "tick":
            return cmd_tick(cfg, db)
        if args.cmd == "digest":
            return cmd_digest(cfg, db, args.hours)
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

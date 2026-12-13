#!/usr/bin/env python3
"""TME TALK — TREASURE 粉丝聊天室（无需登录，零依赖）

模式（都是随机匹配，随时可以退出）：
  duo   1V1 随机匹配
  trio  最多 3 人的随机小房间（2 人即开聊，第 3 人随时可加入）
另有「广场」留言墙：取一个 6 字以内的名字贴便签（文字 80 词以内，或手绘），大家可以点赞，
便签贴出 24 小时后自动消失。

运行： python3 server.py         然后打开 http://localhost:8000
可选环境变量：
  PORT=8000          端口
  TRUST_PROXY=1      部署在反向代理（Render / Railway / Nginx / Cloudflare 等）后面时打开，
                     才会从 X-Forwarded-For / CF-IPCountry 读取真实 IP 和地区
  GEO_LOOKUP=0       关闭 ip-api.com 地区查询（关闭后只能依赖 CF-IPCountry 头）
  DATA_FILE=...      广场便签保存位置（默认 notes.json，和 server.py 同目录）
  UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN
                     填了就把便签存到 Upstash Redis（免费云数据库），服务器重启、重新部署都不会丢
"""
import base64
import collections
import hashlib
import ipaddress
import json
import os
import queue
import re
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PORT = int(os.environ.get("PORT", "8000"))
STARTED = time.time()
TRUST_PROXY = os.environ.get("TRUST_PROXY") == "1"
PROXY_HOPS = max(1, int(os.environ.get("PROXY_HOPS", "1")))   # 没有 CF-Connecting-IP 时，从 X-Forwarded-For 右边数第几项是真实 IP
GEO_LOOKUP = os.environ.get("GEO_LOOKUP", "1") != "0"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
DATA_FILE = os.environ.get("DATA_FILE") or os.path.join(BASE_DIR, "notes.json")

MEMBERS = ["hyunsuk", "jihoon", "yoshi", "junkyu", "jaehyuk", "asahi",
           "doyoung", "haruto", "jeongwoo", "junghwan", "ot10"]
MAX_TEXT = 300
MIN_INTERVAL = 1.0         # 同一 IP 两条消息最短间隔（秒）
TRIO_MAX = 3
GRACE_DUO = 150            # 1V1 聊天中掉线，座位保留 2.5 分钟（切去回个微信、梯子换节点都能接回来）
GRACE_TRIO = 90            # 三人房聊天中掉线保留 1.5 分钟（房间里其他人还能继续聊，不用让空位占太久）
SOFT_GRACE = 15            # 页面关掉 / 刷新后，等 15 秒看会不会回来
WAIT_GRACE = 20            # 还没开始聊（在等匹配）的人，掉线 20 秒就移出队列，免得别人被配给不在线的人
AWAY_AFTER = 8             # 断线超过几秒才告诉对方「TA 网络不稳」（一两秒的抖动不打扰对方）

lock = threading.Lock()
cond = threading.Condition(lock)               # 有新消息时叫醒正在等消息的连接
counters = collections.Counter()               # 连接情况统计（只有数字，不记录任何人的信息），在 /api/health 里看
clients = {}                                   # cid -> Client（所有在线连接）
duo_waiting = []                               # [Client]
trio_rooms = {}                                # rid -> set[Client]
last_sent = {}                                 # ip -> timestamp

# ---------------- 广场（留言墙） ----------------
NOTE_COLORS = ("yellow", "purple", "blue", "pink")
NAME_MAX = 6                 # 名字最多 6 个字符
WORDS_MAX = 80               # 便签最多 80 个词（中文/日文每个字算 1 个词）
NOTE_CHARS_MAX = 400         # 再加一个字符上限，防止一长串没空格的字
IMG_MAX = 150 * 1024         # 手绘图片最大 150KB
NOTES_MAX = 500              # 最多保留最近 500 张便签
NOTE_INTERVAL = 15.0         # 同一 IP 两次贴便签最短间隔（秒）
NOTE_TTL = 24 * 3600         # 便签保留 24 小时
POST_BODY_MAX = 260 * 1024
SALT = os.environ.get("LIKE_SALT") or uuid.uuid4().hex   # 点赞只记 IP 的哈希，不保存 IP 本身
notes = []                   # 最新的在前
notes_ver = 0                # 便签有任何变化就 +1，网页没变化时不用重新下载
ready = False                # 启动时读完数据库才允许贴便签/点赞
last_note = {}               # ip -> timestamp
_CJK = "\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff"
WORD_RE = re.compile(f"[{_CJK}]|(?:(?![{_CJK}])\\w)+")
PNG_PREFIX = "data:image/png;base64,"


def count_words(text: str) -> int:
    return len(WORD_RE.findall(text))


def ip_key(ip: str) -> str:
    return hashlib.sha256((SALT + ip).encode()).hexdigest()[:16]


def note_public(n, viewer):
    d = {k: n[k] for k in ("id", "name", "color", "region", "ts", "likes")}
    d["exp"] = n["ts"] + NOTE_TTL * 1000
    if n.get("img"):
        d["img"] = "/api/img/" + n["id"]        # 图片单独下载，浏览器会缓存
    else:
        d["text"] = n["text"]
    d["liked"] = viewer in n["likers"]
    return d


# ---- 便签存储：有 Upstash 就存云端，否则存本地文件 ----
REDIS_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").strip().rstrip("/")
REDIS_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "").strip()
USE_REDIS = bool(REDIS_URL and REDIS_TOKEN)
redis_ok = False                 # 启动时读取成功才允许写，避免读失败时把云端数据覆盖成空的
redis_jobs = queue.Queue()
K_META, K_NOTE = "tme:meta", "tme:n:"


def redis_pipeline(cmds):
    req = urllib.request.Request(REDIS_URL + "/pipeline", json.dumps(cmds).encode(),
                                 {"Authorization": "Bearer " + REDIS_TOKEN,
                                  "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as r:
        out = json.loads(r.read())
    for x in out:
        if x.get("error"):
            raise RuntimeError(x["error"])
    return [x.get("result") for x in out]


def redis_writer():
    """后台线程：按顺序把改动写到 Upstash，失败会重试，不卡住网页。"""
    while True:
        cmds = redis_jobs.get()
        for attempt in range(5):
            try:
                redis_pipeline(cmds)
                break
            except Exception as e:
                print("Upstash 写入失败，重试中：", e, flush=True)
                time.sleep(2 * (attempt + 1))


# ---- 后台统计：只记数字，不存 IP、不存聊天内容 ----
TZ_OFFSET = 8 * 3600                 # 按 UTC+8（北京 / 新加坡时间）切分每一天
K_DAY, K_UV, K_PEAK = "tme:d:", "tme:uv:", "tme:peak"
DAY_FIELDS = ("visits", "peak", "peakAt", "chats", "messages", "notes")
an = {"day": None, "d": {}, "seen": set(), "peak": {"n": 0, "at": 0}, "dirty": False, "hist": {}}
an_cache = {"t": 0, "data": None}


def day_of(ts=None):
    return time.strftime("%Y-%m-%d", time.gmtime((ts or time.time()) + TZ_OFFSET))


def an_flush_cmds(day, d):
    key = K_DAY + day
    cmds = [["HSET", key] + [x for f in DAY_FIELDS for x in (f, str(d.get(f, 0)))],
            ["EXPIRE", key, str(400 * 86400)],
            ["SET", K_PEAK, json.dumps(an["peak"])]]
    return cmds


def an_today():
    """在锁内调用：拿到今天的计数（过了零点自动换新的一天）。"""
    day = day_of()
    if an["day"] != day:
        if an["day"]:
            an["hist"][an["day"]] = dict(an["d"], uv=len(an["seen"]))
            if USE_REDIS and redis_ok:
                redis_jobs.put(an_flush_cmds(an["day"], an["d"]))
        an["day"], an["d"], an["seen"] = day, {f: 0 for f in DAY_FIELDS}, set()
    return an["d"]


def an_add(field, n=1):
    """在锁内调用。"""
    an_today()[field] += n
    an["dirty"] = True


def an_visit(ip):
    """在锁内调用：今天来过的人数。只保存打乱过的编号（每天换一次），无法反推出 IP。"""
    d = an_today()
    d["visits"] += 1
    an["dirty"] = True
    h = hashlib.sha256(f"{SALT}|{an['day']}|{ip}".encode()).hexdigest()[:16]
    if h not in an["seen"]:
        an["seen"].add(h)
        if USE_REDIS and redis_ok:
            redis_jobs.put([["PFADD", K_UV + an["day"], h], ["EXPIRE", K_UV + an["day"], str(400 * 86400)]])


def an_peak(n):
    """在锁内调用：记录同时在线的最高值。"""
    d = an_today()
    now = int(time.time() * 1000)
    if n > d["peak"]:
        d["peak"], d["peakAt"] = n, now
        an["dirty"] = True
    if n > an["peak"]["n"]:
        an["peak"] = {"n": n, "at": now}
        an["dirty"] = True


def an_load():
    """启动时把今天已有的统计和历史高峰读回来（和启动后新记的数字合并）。"""
    day = day_of()
    try:
        got, peak = redis_pipeline([["HGETALL", K_DAY + day], ["GET", K_PEAK]])
    except Exception as e:
        print("读取统计失败：", e, flush=True)
        return
    old = dict(zip(got[0::2], got[1::2])) if got else {}
    with lock:
        d = an_today()
        for f in ("visits", "chats", "messages", "notes"):
            d[f] += int(old.get(f, 0) or 0)
        if int(old.get("peak", 0) or 0) > d["peak"]:
            d["peak"], d["peakAt"] = int(old["peak"]), int(old.get("peakAt", 0) or 0)
        if peak:
            p = json.loads(peak)
            if p.get("n", 0) > an["peak"]["n"]:
                an["peak"] = {"n": int(p["n"]), "at": int(p.get("at", 0))}
        an["dirty"] = True


def an_flusher():
    """后台线程：每 30 秒把统计写进数据库一次（重启 / 重新部署都不会丢）。"""
    while True:
        time.sleep(30)
        with lock:
            an_today()
            if not (an["dirty"] and USE_REDIS and redis_ok):
                continue
            an["dirty"] = False
            cmds = an_flush_cmds(an["day"], an["d"])
        redis_jobs.put(cmds)


def an_report(days=30):
    """统计页用的数据：历史最高 + 最近 30 天每天的数字。"""
    now = time.time()
    if an_cache["data"] and now - an_cache["t"] < 20:
        return an_cache["data"]
    dates = [day_of(now - i * 86400) for i in range(days)]
    rows = {}
    if USE_REDIS and redis_ok:
        try:
            cmds = []
            for day in dates:
                cmds += [["HGETALL", K_DAY + day], ["PFCOUNT", K_UV + day]]
            res = redis_pipeline(cmds)
            for i, day in enumerate(dates):
                h, uv = res[2 * i], res[2 * i + 1]
                if h or uv:
                    r = dict(zip(h[0::2], h[1::2])) if h else {}
                    rows[day] = {f: int(r.get(f, 0) or 0) for f in DAY_FIELDS}
                    rows[day]["uv"] = int(uv or 0)
        except Exception as e:
            print("读取统计失败：", e, flush=True)
    with lock:
        for day, r in an["hist"].items():
            rows.setdefault(day, r)
        d = dict(an_today())
        uv = max(len(an["seen"]), rows.get(an["day"], {}).get("uv", 0))
        rows[an["day"]] = dict(d, uv=uv)
        peak = dict(an["peak"])
        online = sum(1 for c in clients.values() if not c.gone and c.streams > 0)
    out = {"tz": "UTC+8", "now": int(now * 1000), "online": online, "allTimePeak": peak,
           "days": [dict(rows[day], date=day) if day in rows else {"date": day} for day in dates]}
    an_cache.update(t=now, data=out)
    return out


def note_dump(n):
    return json.dumps(dict(n, likers=sorted(n["likers"])), ensure_ascii=False)


def add_loaded(raw_notes):
    for n in raw_notes[:NOTES_MAX]:
        n["likers"] = set(n.get("likers", []))
        n["likes"] = len(n["likers"])
        notes.append(n)


def load_notes():
    global SALT, redis_ok, ready
    try:
        _load_notes()
    finally:
        with lock:
            purge_expired()
            ready = True


def _load_notes():
    global SALT, redis_ok
    if USE_REDIS:
        for attempt in range(6):
            try:
                meta = redis_pipeline([["GET", K_META]])[0]
                if meta:
                    meta = json.loads(meta)
                    SALT = meta.get("salt") or SALT
                    ids = meta.get("ids", [])[:NOTES_MAX]
                    loaded = []
                    for i in range(0, len(ids), 40):     # 分批读，单次响应不会太大
                        chunk = ids[i:i + 40]
                        for v in redis_pipeline([["MGET"] + [K_NOTE + x for x in chunk]])[0]:
                            if v:
                                loaded.append(json.loads(v))
                    add_loaded(loaded)
                redis_ok = True
                threading.Thread(target=redis_writer, daemon=True).start()
                an_load()
                print(f"已连接 Upstash，读取到 {len(notes)} 张便签", flush=True)
                return
            except Exception as e:
                print("连接 Upstash 失败，重试中：", e, flush=True)
                time.sleep(3)
        print("⚠️ 连不上 Upstash：这次运行的便签只存在内存里，重启会丢失", flush=True)
        return
    try:
        with open(DATA_FILE, encoding="utf-8") as f:
            data = json.load(f)
        SALT = data.get("salt") or SALT
        add_loaded(data.get("notes", []))
    except (FileNotFoundError, ValueError, OSError):
        pass


def save_notes(changed=(), removed=(), index=False):
    """在锁内调用。changed：有改动的便签；removed：删掉的便签 id；index：便签列表有变化。"""
    if USE_REDIS:
        if not redis_ok:
            return
        now_ms = time.time() * 1000
        cmds = [["SET", K_NOTE + n["id"], note_dump(n), "EX",
                 str(max(1, int((n["ts"] + NOTE_TTL * 1000 - now_ms) / 1000)))]   # 到期后数据库自动删除
                for n in changed]
        if removed:
            cmds.append(["DEL"] + [K_NOTE + x for x in removed])
        if index:
            cmds.append(["SET", K_META, json.dumps({"salt": SALT, "ids": [n["id"] for n in notes]})])
        if cmds:
            redis_jobs.put(cmds)
        return
    try:   # 本地文件：先写临时文件再改名，避免写到一半坏掉
        tmp = DATA_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"salt": SALT, "notes": [dict(n, likers=sorted(n["likers"])) for n in notes]},
                      f, ensure_ascii=False)
        os.replace(tmp, DATA_FILE)
    except OSError:
        pass


def bump():
    global notes_ver
    notes_ver += 1


def purge_expired():
    """在锁内调用：去掉超过 24 小时的便签。"""
    cutoff = time.time() * 1000 - NOTE_TTL * 1000
    gone = [n["id"] for n in notes if n["ts"] < cutoff]
    if gone:
        notes[:] = [n for n in notes if n["ts"] >= cutoff]
        bump()
        save_notes(removed=gone, index=True)


def valid_png(data_url: str) -> bool:
    if not data_url.startswith(PNG_PREFIX) or len(data_url) > IMG_MAX * 4 // 3 + 64:
        return False
    try:
        raw = base64.b64decode(data_url[len(PNG_PREFIX):], validate=True)
    except ValueError:
        return False
    return raw.startswith(b"\x89PNG\r\n\x1a\n") and len(raw) <= IMG_MAX


# ---------------- IP / 地区 ----------------
def mask_ip(ip: str) -> str:
    """只显示 IP 前两段，例如 121.134 —— 能区分人，又不暴露完整地址。"""
    if "." in ip:
        p = ip.split(".")
        return f"{p[0]}.{p[1]}"
    parts = [p for p in ip.split(":") if p]
    return ":".join(parts[:2]) or "?"


geo_cache = {}


def lookup_region(ip: str, headers) -> str:
    """返回两位国家/地区代码。中国大陆 CN、香港 HK、澳门 MO、台湾 TW 各自独立。
    LOCAL = 本机/局域网，XX = 查不到。"""
    if TRUST_PROXY:
        cf = headers.get("CF-IPCountry") or headers.get("X-Vercel-IP-Country")
        if cf and len(cf) == 2 and cf.upper() not in ("XX", "T1"):
            return cf.upper()
    try:
        if not ipaddress.ip_address(ip).is_global:
            return "LOCAL"
    except ValueError:
        return "XX"
    if not GEO_LOOKUP:
        return "XX"
    if ip in geo_cache:
        return geo_cache[ip]
    code = "XX"
    try:
        with urllib.request.urlopen(
                f"http://ip-api.com/json/{ip}?fields=countryCode", timeout=3) as r:
            code = (json.loads(r.read()).get("countryCode") or "XX").upper()
    except Exception:
        pass
    if len(geo_cache) > 20000:
        geo_cache.clear()
    geo_cache[ip] = code
    return code


# ---------------- 连接 ----------------
class Client:
    """一个聊天的人。消息先按顺序编号放进 log，再由长连接或轮询送出去。
    断线重连时告诉服务器「我收到第几条了」，就从下一条接着补，不会丢也不会重复。"""

    def __init__(self, ip, region, bias, mode):
        self.cid = uuid.uuid4().hex            # 私密：用来发消息
        self.pid = uuid.uuid4().hex[:10]       # 公开：用来区分「是不是我」
        self.ip = ip
        self.region = region
        self.bias = bias
        self.mode = mode
        self.room = None                       # 房间 id
        self.peers = None                      # duo/trio: 同房间成员 set
        self.log = collections.deque(maxlen=400)   # (编号, 事件名, 数据 JSON)
        self.seq = 0
        self.stats_dirty = False               # 在线人数有变化（不需要补发，只发最新的）
        self.gen = 0                           # 第几条长连接（新连接来了，旧的自动退出）
        self.streams = 0                       # 正在连着的长连接 / 轮询数量
        self.last_seen = time.time()
        self.away = False                      # 已经告诉对方「网络不稳」了
        self.gone = False
        self.mids = collections.deque(maxlen=60)   # 最近发过的消息编号，重试时不重复发
        self.polling = False
        self.soft = 0                          # 页面被关掉 / 刷新的时间：15 秒内回来就接上，不回来就放座位

    def public(self):
        return {"pid": self.pid, "bias": self.bias, "region": self.region}   # 不再把 IP 发给任何人

    def send(self, event, data):
        """在锁内调用。"""
        if event == "stats":
            self.stats_dirty = True
        else:
            self.seq += 1
            self.log.append((self.seq, event, json.dumps(data, ensure_ascii=False)))
        cond.notify_all()

    def pending(self, after):
        return [x for x in self.log if x[0] > after]


def send_all(targets, event, data):
    for c in list(targets):
        c.send(event, data)


def is_live(c):
    """真的连着（或者刚刚还在）。掉线的人不参与匹配，也不算进在线人数。"""
    return not c.gone and (c.streams > 0 or time.time() - c.last_seen < 2)


def in_conversation(c):
    return bool(c.peers) and len(c.peers) >= 2


def stats():
    return {"duo": sum(1 for c in duo_waiting if is_live(c)),
            "trio": sum(1 for s in trio_rooms.values() for c in s if is_live(c)),
            "trioWaiting": sum(1 for s in trio_rooms.values() if len(s) < TRIO_MAX and any(is_live(c) for c in s))}


def push_stats():
    send_all(clients.values(), "stats", stats())


def join(c: Client):
    """在锁内调用：把连接放进对应房间 / 匹配队列。"""
    c.send("hello", {"pid": c.pid, "me": c.public()})
    if c.mode == "duo":
        other = next((x for x in duo_waiting if is_live(x)), None)   # 只和真正连着的人配对
        if other:
            duo_waiting.remove(other)
            rid = uuid.uuid4().hex[:8]
            pair = {c, other}
            for x in pair:
                x.room, x.peers = rid, pair
            send_all(pair, "matched", {"members": [x.public() for x in pair]})
            an_add("chats")
        else:
            duo_waiting.append(c)
            c.send("waiting", {})
    else:  # trio
        # 优先加入正在等人的房间（只有 1 人的先补，凑齐 2 人就能开聊）
        # 房间里至少要有一个真正连着的人，才往里放（不然就是对着空气聊天）
        candidates = sorted((s for s in trio_rooms.values()
                             if len(s) < TRIO_MAX and any(is_live(x) for x in s)), key=len)
        target = None
        for s in candidates:
            if len(s) == 1:
                target = s
                break
        if target is None and candidates:
            target = candidates[0]
        if target is None:
            rid = uuid.uuid4().hex[:8]
            target = set()
            trio_rooms[rid] = target
        else:
            rid = next(k for k, v in trio_rooms.items() if v is target)
        c.room, c.peers = rid, target
        others = list(target)
        target.add(c)
        if len(others) == 1:
            an_add("chats")          # 房间里凑齐 2 人，算开了一场聊天
        if others:
            c.send("matched", {"members": [x.public() for x in target]})
            send_all(others, "join", {"member": c.public(), "members": [x.public() for x in target]})
        else:
            c.send("waiting", {})


def finalize(c: Client):
    """真正离开（主动离开，或断线超过 GRACE 秒）。"""
    with lock:
        if c.gone:
            return
        c.gone = True
        leave(c)
        push_stats()
        cond.notify_all()


def mark_seen(c: Client):
    """在锁内调用：这个人还在线。之前提示过「网络不稳」的，告诉对方 TA 回来了。"""
    c.last_seen = time.time()
    if c.away:
        c.away = False
        if c.peers:
            send_all(c.peers - {c}, "back", {"member": c.public()})


def reaper():
    """后台每 2 秒检查一次：谁断线太久了。"""
    while True:
        time.sleep(2)
        now = time.time()
        with lock:
            an_peak(sum(1 for c in clients.values() if not c.gone and c.streams > 0))
            changed = False
            for c in list(clients.values()):
                if c.gone or (c.streams > 0 and not c.soft):
                    continue
                idle = now - (c.soft or c.last_seen)
                limit = (GRACE_DUO if c.mode == "duo" else GRACE_TRIO) if in_conversation(c) else WAIT_GRACE
                if c.soft:
                    limit = SOFT_GRACE
                if idle > limit:
                    counters["seat_timeout"] += 1
                    c.gone = True
                    leave(c)
                    changed = True
                elif idle > AWAY_AFTER and not c.away:
                    c.away = True
                    if c.peers:
                        send_all(c.peers - {c}, "away", {"member": c.public()})
            if changed:
                push_stats()
                cond.notify_all()


def wait_events(c: Client, after, timeout, gen=None):
    """在锁内调用：等到有新消息（或超时）。返回 None 表示这条连接该退出了。"""
    end = time.time() + timeout
    while True:
        if c.gone or (gen is not None and c.gen != gen):
            return None
        ev = c.pending(after)
        if ev or c.stats_dirty:
            return ev
        left = end - time.time()
        if left <= 0:
            return []
        cond.wait(left)


def leave(c: Client):
    """在锁内调用：真正离开房间时清理。"""
    clients.pop(c.cid, None)
    if c.mode == "duo":
        if c in duo_waiting:
            duo_waiting.remove(c)
        if c.peers:
            c.peers.discard(c)
            send_all(c.peers, "ended", {"member": c.public()})
            for x in c.peers:
                x.peers = set()     # 1V1 对方离开后，这个房间就结束了
    elif c.mode == "trio" and c.peers is not None:
        c.peers.discard(c)
        send_all(c.peers, "leave", {"member": c.public(), "members": [x.public() for x in c.peers]})
        if not c.peers:
            trio_rooms.pop(c.room, None)


# ---------------- HTTP ----------------
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "TmeTalk"

    def log_message(self, fmt, *args):
        pass  # 不在终端里打印请求（也不记录聊天内容）

    def client_ip(self):
        if TRUST_PROXY:
            # Render 前面是 Cloudflare：CF-Connecting-IP 由 Cloudflare 填写，用户伪造的会被覆盖。
            # X-Forwarded-For 的第一项是用户自己可以随便写的，不能用来显示身份。
            cf = (self.headers.get("CF-Connecting-IP") or "").strip()
            if cf:
                return cf
            fwd = [p.strip() for p in (self.headers.get("X-Forwarded-For") or "").split(",") if p.strip()]
            if fwd:
                return fwd[-PROXY_HOPS] if len(fwd) >= PROXY_HOPS else fwd[0]
        ip = self.client_address[0]
        return ip[7:] if ip.startswith("::ffff:") else ip

    def send_json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_static(self, name, ctype):
        try:
            with open(os.path.join(STATIC_DIR, name), "rb") as f:
                body = f.read()
        except FileNotFoundError:
            return self.send_json(404, {"error": "not found"})
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path in ("/", "/index.html"):
            with lock:
                an_visit(self.client_ip())
            return self.send_static("index.html", "text/html; charset=utf-8")
        if url.path in ("/stats", "/stats.html"):
            return self.send_static("stats.html", "text/html; charset=utf-8")
        if url.path == "/api/analytics":
            return self.send_json(200, an_report())
        if url.path == "/api/stats":
            with lock:
                return self.send_json(200, stats())
        if url.path == "/api/stream":
            return self.stream(parse_qs(url.query))
        if url.path == "/api/poll":
            return self.poll(parse_qs(url.query))
        if url.path == "/api/notes":
            viewer = ip_key(self.client_ip())
            since = (parse_qs(url.query).get("v") or [""])[0]
            with lock:
                purge_expired()
                now = int(time.time() * 1000)
                if since == str(notes_ver):
                    return self.send_json(200, {"same": True, "v": notes_ver, "now": now})
                return self.send_json(200, {"notes": [note_public(n, viewer) for n in notes],
                                            "v": notes_ver, "now": now})
        if url.path.startswith("/api/img/"):
            nid = url.path[len("/api/img/"):]
            with lock:
                n = next((x for x in notes if x["id"] == nid and x.get("img")), None)
                img = n["img"] if n else None
            if not img:
                return self.send_json(404, {"error": "not found"})
            body = base64.b64decode(img[len(PNG_PREFIX):])
            self.send_response(200)
            self.send_header("Content-Type", "image/png")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "public, max-age=86400, immutable")
            self.end_headers()
            return self.wfile.write(body)
        if url.path == "/api/health":
            with lock:
                storage = "upstash" if USE_REDIS and redis_ok else ("memory" if USE_REDIS else "file")
                live = [c for c in clients.values() if not c.gone]
                chat = {"online": len(live),
                        "connected": sum(1 for c in live if c.streams > 0),
                        "reconnecting": sum(1 for c in live if c.streams == 0),
                        "polling": sum(1 for c in live if c.polling),
                        "since_start": dict(counters),
                        "uptime_min": int((time.time() - STARTED) / 60)}
                return self.send_json(200, {"ok": True, "storage": storage, "ready": ready,
                                            "notes": len(notes), "chat": chat})
        self.send_json(404, {"error": "not found"})

    def read_json(self, limit):
        try:
            length = int(self.headers.get("Content-Length", 0))
        except ValueError:
            return None
        if length > limit:
            return None
        try:
            data = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, UnicodeDecodeError):
            return None
        return data if isinstance(data, dict) else None

    def do_POST(self):
        path = urlparse(self.path).path
        routes = {"/api/send": (self.post_send, 4096),
                  "/api/notes": (self.post_note, POST_BODY_MAX),
                  "/api/like": (self.post_like, 1024),
                  "/api/leave": (self.post_leave, 1024),
                  "/api/join": (self.post_join, 1024),
                  "/api/notes/delete": (self.post_delete, 1024)}
        if path not in routes:
            return self.send_json(404, {"error": "not found"})
        fn, limit = routes[path]
        if path in ("/api/notes", "/api/like", "/api/notes/delete") and not ready:
            return self.send_json(503, {"error": "starting"})
        data = self.read_json(limit)
        if data is None:
            self.close_connection = True
            return self.send_json(400, {"error": "bad request"})
        fn(data)

    # ---- 广场 ----
    def post_note(self, data):
        name = re.sub(r"[\x00-\x1f\x7f]", "", str(data.get("name", ""))).strip()
        color = data.get("color")
        text = str(data.get("text") or "").strip()
        img = data.get("img")
        if not name or len(name) > NAME_MAX or color not in NOTE_COLORS:
            return self.send_json(400, {"error": "bad request"})
        if img:
            if not isinstance(img, str) or not valid_png(img):
                return self.send_json(400, {"error": "bad image"})
            text = ""
        else:
            img = None
            if not text or len(text) > NOTE_CHARS_MAX or count_words(text) > WORDS_MAX:
                return self.send_json(400, {"error": "too long"})
        ip = self.client_ip()
        now = time.time()
        region = lookup_region(ip, self.headers)
        with lock:
            if now - last_note.get(ip, 0) < NOTE_INTERVAL:
                return self.send_json(429, {"error": "slow down"})
            last_note[ip] = now
            if len(last_note) > 50000:
                last_note.clear()
            n = {"id": uuid.uuid4().hex[:12], "key": uuid.uuid4().hex, "name": name, "color": color,
                 "text": text, "img": img, "region": region, "ts": int(now * 1000),
                 "likes": 0, "likers": set()}
            notes.insert(0, n)
            an_add("notes")
            dropped = [x["id"] for x in notes[NOTES_MAX:]]
            del notes[NOTES_MAX:]
            save_notes(changed=[n], removed=dropped, index=True)
            bump()
            out = note_public(n, ip_key(ip))
        self.send_json(200, {"note": out, "key": n["key"]})

    def post_like(self, data):
        viewer = ip_key(self.client_ip())
        with lock:
            purge_expired()
            n = next((x for x in notes if x["id"] == data.get("id")), None)
            if not n:
                return self.send_json(404, {"error": "not found"})
            if viewer in n["likers"]:
                n["likers"].discard(viewer)
            else:
                n["likers"].add(viewer)
            n["likes"] = len(n["likers"])
            save_notes(changed=[n])
            bump()
            self.send_json(200, {"likes": n["likes"], "liked": viewer in n["likers"]})

    def post_delete(self, data):
        with lock:
            n = next((x for x in notes if x["id"] == data.get("id")), None)
            if not n or not data.get("key") or data.get("key") != n.get("key"):
                return self.send_json(403, {"error": "forbidden"})
            notes.remove(n)
            save_notes(removed=[n["id"]], index=True)
            bump()
        self.send_json(200, {"ok": True})

    # ---- 聊天 ----
    def post_leave(self, data):
        """点返回 / 换一个 / 关掉页面时主动离开，对方马上就能知道。"""
        with lock:
            c = clients.get(str(data.get("cid", "")))
        if c and data.get("soft"):
            # 页面被关掉或刷新：可能马上就回来（刷新、手机系统重新加载），先不结束，15 秒没回来再放座位
            with lock:
                c.soft = time.time()
        elif c:
            finalize(c)
        self.send_json(200, {"ok": True})

    def post_send(self, data):
        text = str(data.get("text", "")).strip()[:MAX_TEXT]
        mid = str(data.get("mid", ""))[:40]
        now = time.time()
        with lock:
            # 只认随机身份码 cid（128 位，猜不到）。不再核对 IP：挂梯子的人每个请求的 IP 可能都不一样
            c = clients.get(str(data.get("cid", "")))
            if not c or c.gone or not text:
                return self.send_json(400, {"error": "bad request"})
            if mid and mid in c.mids:               # 网络不好时网页会重试，同一条不重复发
                return self.send_json(200, {"ok": True, "dup": True})
            if c.peers and len(c.peers) >= 2:
                targets = c.peers
            else:
                return self.send_json(409, {"error": "no partner"})
            if now - last_sent.get(c.cid, 0) < MIN_INTERVAL:
                return self.send_json(429, {"error": "slow down"})
            last_sent[c.cid] = now
            if len(last_sent) > 50000:
                last_sent.clear()
            if mid:
                c.mids.append(mid)
            mark_seen(c)
            msg = dict(c.public(), id=mid or uuid.uuid4().hex[:12], text=text, ts=int(now * 1000))
            send_all(targets, "msg", msg)
            an_add("messages")
        self.send_json(200, {"ok": True})

    def new_client(self, mode, bias):
        ip = self.client_ip()
        c = Client(ip, lookup_region(ip, self.headers), bias, mode)
        with lock:
            clients[c.cid] = c
            c.send("auth", {"cid": c.cid})
            join(c)
            push_stats()
        return c

    def post_join(self, data):
        """备用方式（轮询）开始聊天：长连接连不上时用。"""
        mode, bias = data.get("mode"), data.get("bias")
        if mode not in ("duo", "trio") or bias not in MEMBERS:
            return self.send_json(400, {"error": "bad request"})
        c = self.new_client(mode, bias)
        with lock:
            counters["poll_join"] += 1
        self.send_json(200, {"cid": c.cid})

    def poll(self, qs):
        """备用方式：最多等 20 秒，有新消息就马上返回。"""
        cid = (qs.get("cid") or [""])[0]
        try:
            after = int((qs.get("after") or ["0"])[0])
        except ValueError:
            after = 0
        with lock:
            c = clients.get(cid)
            if not c or c.gone:
                counters["poll_expired"] += 1
                return self.send_json(200, {"expired": True})
            if not c.polling:
                c.polling = True
                counters["switched_to_poll"] += 1
            c.streams += 1
            c.soft = 0
            mark_seen(c)
        try:
            with lock:
                ev = wait_events(c, after, 20)
                st = None
                if ev is not None and c.stats_dirty:
                    c.stats_dirty = False
                    st = stats()
        finally:
            with lock:
                c.streams -= 1
                c.last_seen = time.time()
        if ev is None:
            return self.send_json(200, {"expired": True})
        body = ('{"events":[' + ",".join(
            f'{{"seq":{n},"event":"{e}","data":{d}}}' for n, e, d in ev) + '],"stats":' +
            json.dumps(st) + "}").encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def stream(self, qs):
        mode = (qs.get("mode") or [""])[0]
        bias = (qs.get("bias") or [""])[0]
        if mode not in ("duo", "trio") or bias not in MEMBERS:
            return self.send_json(400, {"error": "bad request"})
        resume = (qs.get("resume") or [""])[0]
        try:
            after = int((qs.get("after") or ["0"])[0])
        except ValueError:
            after = 0

        c = None
        if resume:
            with lock:
                c = clients.get(resume)
                if c and (c.gone or c.mode != mode):
                    c = None
                if c:
                    c.soft = 0
            with lock:
                counters["resume_ok" if c else "resume_expired"] += 1
            if not c:   # 座位已经没了（断线太久 / 服务器重启过）
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(b"event: expired\ndata: {}\n\n")
                return

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "keep-alive")
        self.end_headers()

        if c is None:
            c = self.new_client(mode, bias)
            after = 0
        with lock:
            c.gen += 1
            my_gen = c.gen
            c.streams += 1
            c.ip = self.client_ip()
            mark_seen(c)
            cond.notify_all()          # 让同一个人的旧连接退出
        cursor = after
        try:
            self.wfile.write(b"retry: 2000\n: open\n\n")
            self.wfile.flush()
            while True:
                with lock:
                    ev = wait_events(c, cursor, 5, my_gen)
                    if ev is None:
                        break
                    st = None
                    if c.stats_dirty:
                        c.stats_dirty = False
                        st = json.dumps(stats())
                out = [f"id: {n}\nevent: {e}\ndata: {d}\n\n" for n, e, d in ev]
                if st:
                    out.append(f"event: stats\ndata: {st}\n\n")
                # 没消息就发心跳。用真正的事件（不是注释），网页才收得到，才能发现「连接悄悄断了」
                self.wfile.write(("".join(out) or "event: ping\ndata: {}\n\n").encode())
                self.wfile.flush()
                if ev:
                    cursor = ev[-1][0]
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            with lock:
                c.streams -= 1
                c.last_seen = time.time()


class Server(ThreadingHTTPServer):
    daemon_threads = True


if __name__ == "__main__":
    threading.Thread(target=reaper, daemon=True).start()
    threading.Thread(target=an_flusher, daemon=True).start()
    threading.Thread(target=load_notes, daemon=True).start()   # 先让网站能打开，再在后台读便签
    print(f"TME TALK 已启动 → http://localhost:{PORT}  (Ctrl+C 停止)")
    Server(("0.0.0.0", PORT), Handler).serve_forever()

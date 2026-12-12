#!/usr/bin/env python3
"""TME TALK — TREASURE 粉丝聊天室（无需登录，零依赖）

模式：
  open  开放聊天：按房间（全球 / 中文 / 한국어 / 日本語 / English）所有人一起聊
  duo   1V1 随机匹配
  trio  最多 3 人的随机小房间（2 人即开聊，第 3 人随时可加入）

运行： python3 server.py         然后打开 http://localhost:8000
可选环境变量：
  PORT=8000          端口
  TRUST_PROXY=1      部署在反向代理（Render / Railway / Nginx / Cloudflare 等）后面时打开，
                     才会从 X-Forwarded-For / CF-IPCountry 读取真实 IP 和地区
  GEO_LOOKUP=0       关闭 ip-api.com 地区查询（关闭后只能依赖 CF-IPCountry 头）
"""
import ipaddress
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PORT = int(os.environ.get("PORT", "8000"))
TRUST_PROXY = os.environ.get("TRUST_PROXY") == "1"
PROXY_HOPS = max(1, int(os.environ.get("PROXY_HOPS", "1")))   # 没有 CF-Connecting-IP 时，从 X-Forwarded-For 右边数第几项是真实 IP
GEO_LOOKUP = os.environ.get("GEO_LOOKUP", "1") != "0"
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

OPEN_ROOMS = ["global", "zh", "ko", "ja", "en"]
MEMBERS = ["hyunsuk", "jihoon", "yoshi", "junkyu", "jaehyuk", "asahi",
           "doyoung", "haruto", "jeongwoo", "junghwan", "ot10"]
HISTORY_SIZE = 60          # 开放房间只在内存里保留最近 60 条，重启即清空；私聊房间不留记录
MAX_TEXT = 300
MIN_INTERVAL = 1.0         # 同一 IP 两条消息最短间隔（秒）
TRIO_MAX = 3

lock = threading.Lock()
clients = {}                                   # cid -> Client（所有在线连接）
open_rooms = {r: set() for r in OPEN_ROOMS}    # room -> set[Client]
history = {r: [] for r in OPEN_ROOMS}
duo_waiting = []                               # [Client]
trio_rooms = {}                                # rid -> set[Client]
last_sent = {}                                 # ip -> timestamp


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
    def __init__(self, ip, region, bias, mode):
        self.cid = uuid.uuid4().hex            # 私密：用来发消息
        self.pid = uuid.uuid4().hex[:10]       # 公开：用来区分「是不是我」
        self.ip = ip
        self.mask = mask_ip(ip)
        self.region = region
        self.bias = bias
        self.mode = mode
        self.room = None                       # open: 房间名；duo/trio: 房间 id
        self.peers = None                      # duo/trio: 同房间成员 set
        self.q = queue.Queue(maxsize=500)

    def public(self):
        return {"pid": self.pid, "bias": self.bias, "ip": self.mask, "region": self.region}

    def send(self, event, data):
        try:
            self.q.put_nowait(f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n")
        except queue.Full:
            pass


def send_all(targets, event, data):
    for c in list(targets):
        c.send(event, data)


def stats():
    return {"open": {r: len(s) for r, s in open_rooms.items()},
            "duo": len(duo_waiting),
            "trio": sum(len(s) for s in trio_rooms.values()),
            "trioWaiting": sum(1 for s in trio_rooms.values() if len(s) < TRIO_MAX)}


def push_stats():
    send_all(clients.values(), "stats", stats())


def join(c: Client, room):
    """在锁内调用：把连接放进对应房间 / 匹配队列。"""
    if c.mode == "open":
        c.room = room
        open_rooms[room].add(c)
        c.send("hello", {"pid": c.pid, "me": c.public(), "history": history[room]})
        return

    c.send("hello", {"pid": c.pid, "me": c.public()})
    if c.mode == "duo":
        if duo_waiting:
            other = duo_waiting.pop(0)
            rid = uuid.uuid4().hex[:8]
            pair = {c, other}
            for x in pair:
                x.room, x.peers = rid, pair
            send_all(pair, "matched", {"members": [x.public() for x in pair]})
        else:
            duo_waiting.append(c)
            c.send("waiting", {})
    else:  # trio
        # 优先加入正在等人的房间（只有 1 人的先补，凑齐 2 人就能开聊）
        candidates = sorted((s for s in trio_rooms.values() if len(s) < TRIO_MAX), key=len)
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
        if others:
            c.send("matched", {"members": [x.public() for x in target]})
            send_all(others, "join", {"member": c.public(), "members": [x.public() for x in target]})
        else:
            c.send("waiting", {})


def leave(c: Client):
    """在锁内调用：连接断开时清理。"""
    clients.pop(c.cid, None)
    if c.mode == "open":
        open_rooms[c.room].discard(c)
    elif c.mode == "duo":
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
            return self.send_static("index.html", "text/html; charset=utf-8")
        if url.path == "/api/stats":
            with lock:
                return self.send_json(200, stats())
        if url.path == "/api/stream":
            return self.stream(parse_qs(url.query))
        self.send_json(404, {"error": "not found"})

    def do_POST(self):
        if urlparse(self.path).path != "/api/send":
            return self.send_json(404, {"error": "not found"})
        try:
            length = min(int(self.headers.get("Content-Length", 0)), 4096)
            data = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, json.JSONDecodeError):
            return self.send_json(400, {"error": "bad request"})

        text = str(data.get("text", "")).strip()[:MAX_TEXT]
        ip = self.client_ip()
        now = time.time()
        with lock:
            c = clients.get(str(data.get("cid", "")))
            if not c or c.ip != ip or not text:
                return self.send_json(400, {"error": "bad request"})
            if c.mode == "open":
                targets = open_rooms[c.room]
            elif c.peers and len(c.peers) >= 2:
                targets = c.peers
            else:
                return self.send_json(409, {"error": "no partner"})
            if now - last_sent.get(ip, 0) < MIN_INTERVAL:
                return self.send_json(429, {"error": "slow down"})
            last_sent[ip] = now
            if len(last_sent) > 50000:
                last_sent.clear()
            msg = dict(c.public(), id=uuid.uuid4().hex[:12], text=text, ts=int(now * 1000))
            if c.mode == "open":
                history[c.room].append(msg)
                del history[c.room][:-HISTORY_SIZE]
            send_all(targets, "msg", msg)
        self.send_json(200, {"ok": True})

    def stream(self, qs):
        mode = (qs.get("mode") or ["open"])[0]
        room = (qs.get("room") or [""])[0]
        bias = (qs.get("bias") or [""])[0]
        if mode not in ("open", "duo", "trio") or bias not in MEMBERS \
                or (mode == "open" and room not in OPEN_ROOMS):
            return self.send_json(400, {"error": "bad request"})

        ip = self.client_ip()
        c = Client(ip, lookup_region(ip, self.headers), bias, mode)

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "keep-alive")
        self.end_headers()

        with lock:
            clients[c.cid] = c
            c.send("auth", {"cid": c.cid})
            join(c, room)
            push_stats()
        try:
            while True:
                try:
                    chunk = c.q.get(timeout=15)
                except queue.Empty:
                    chunk = ": ping\n\n"   # 心跳，顺便检测断线
                self.wfile.write(chunk.encode())
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            with lock:
                leave(c)
                push_stats()


class Server(ThreadingHTTPServer):
    daemon_threads = True


if __name__ == "__main__":
    print(f"TME TALK 已启动 → http://localhost:{PORT}  (Ctrl+C 停止)")
    Server(("0.0.0.0", PORT), Handler).serve_forever()

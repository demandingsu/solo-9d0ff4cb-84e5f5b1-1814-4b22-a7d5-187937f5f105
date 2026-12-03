"""双屏台词场控系统。

- 场控页（/）：粘贴台词、翻页、查看两块屏的确认状态、停用/复接副屏。
- 主屏（/screen/main）与副屏（/screen/sub）：SSE 长连接接收当前句，换句后自动回报。
- 所有状态保存在单进程内存中，依赖线程锁保护；Docker 中以单 worker 运行。

副屏慢读/卡网时的关键保证：
- 每条 SSE 连接的待发字幕有固定上限（``MAX_PENDING_LINES``），满了新字幕顶掉
  旧字幕，场控线程永远不会因为副屏不读取而阻塞，场控仍可停用副屏、继续操作；
- 副屏停用期间不再给它排字幕，主屏照常单屏播放；
- 副屏恢复读取时：仍停用就显示待机；已重新启用则只补播“当前句”，停用期间
  的字幕一律跳过；副屏确认这次补播后才恢复双屏翻句；
- 每次停用/启用/新连接都会推进该屏的连接世代 ``epoch``，回报必须带回当前
  世代，停用前发出、晚到的回报即便句下标相同也一律拒绝；
- 新页面顶替旧连接时，旧连接的邮箱（含积压）被立即释放，旧连接退出后
  新页面照常播放与回报。
"""

import json
import queue
import threading
import uuid
from datetime import datetime

from flask import Flask, jsonify, render_template, request, Response

from mailbox import Mailbox

app = Flask(__name__)

# 单条 SSE 连接允许积压的字幕条数上限；超过后新字幕顶掉最旧字幕
MAX_PENDING_LINES = 8

# ---------------------------------------------------------------------------
# 全局状态
# ---------------------------------------------------------------------------

SCREEN_NAMES = ("main", "sub")

_lock = threading.RLock()
_state = {
    "lines": [],          # 台词列表，一行一句
    "index": -1,          # 当前句下标，-1 表示尚未开始
    "log": [],            # 操作/事件日志
    "advance_tokens": {}, # 翻页幂等令牌 -> 生效后的 index
}
_screens = {
    name: {
        "enabled": True,
        "conn": None,             # 当前有效连接 id，None 表示离线
        "mailbox": None,          # 当前连接的 SSE 邮箱（固定上限）
        "epoch": 0,               # 连接世代：停用/启用/换连接时 +1
        "acked_index": None,      # 已确认显示的句下标
        "awaiting_catchup": None, # 复接后待确认追上的句下标
    }
    for name in SCREEN_NAMES
}


def _log(message):
    with _lock:
        _state["log"].append({
            "time": datetime.now().strftime("%H:%M:%S"),
            "message": message,
        })
        if len(_state["log"]) > 100:
            del _state["log"][:-100]


def _push(screen_name, event):
    """向某块屏当前连接的邮箱推送事件（调用方无需持锁，本函数自取锁）。

    事件统一附带该屏当前连接世代 epoch，屏幕回报时原样带回，用于拒绝
    停用前发出、晚到的回报。停用中的屏不再接收字幕。
    """
    with _lock:
        sc = _screens[screen_name]
        mb = sc["mailbox"]
        if mb is None:
            return False, False
        event = dict(event)
        event["epoch"] = sc["epoch"]
        if event.get("type") == "line":
            if not sc["enabled"]:
                # 停用期间不给副屏排字幕，也就不会产生积压
                return False, False
            dropped = mb.put_line(event)
            if dropped:
                _log(f"{'主屏' if screen_name == 'main' else '副屏'}读取过慢，"
                     f"已丢弃最旧待发字幕（上限 {MAX_PENDING_LINES} 条）")
            return True, dropped
        mb.put_control(event)
        return True, False


def _screen_payload(name, sc):
    """组装单块屏对外可见的状态。"""
    index = _state["index"]
    mb = sc["mailbox"]
    if not sc["enabled"]:
        status = "disabled"          # 已停用
    elif sc["conn"] is None:
        status = "offline"           # 离线
    elif sc["awaiting_catchup"] == index and index >= 0:
        status = "catching_up"       # 复接中，等待确认追上
    elif sc["acked_index"] == index and index >= 0:
        status = "synced"            # 已确认当前句
    else:
        status = "waiting"           # 在线但尚未确认当前句
    return {
        "name": name,
        "enabled": sc["enabled"],
        "online": sc["conn"] is not None,
        "conn": sc["conn"],
        "epoch": sc["epoch"],
        "acked_index": sc["acked_index"],
        "awaiting_catchup": sc["awaiting_catchup"],
        "pending_lines": mb.pending_lines() if mb is not None else 0,
        "max_pending_lines": MAX_PENDING_LINES,
        "status": status,
    }


def _public_state():
    """场控页轮询用的完整状态。"""
    with _lock:
        lines = list(_state["lines"])
        index = _state["index"]
        screens = [_screen_payload(name, _screens[name]) for name in SCREEN_NAMES]

        enabled_screens = [s for s in screens if s["enabled"]]
        unconfirmed = [
            s["name"] for s in enabled_screens
            if not (index >= 0 and s["acked_index"] == index)
        ]
        reasons = []
        if not lines:
            reasons.append("尚未加载台词")
        elif index >= len(lines) - 1 and index >= 0:
            reasons.append("已是最后一句")
        elif index >= 0 and unconfirmed:
            labels = {"main": "主屏", "sub": "副屏"}
            reasons.append("等待确认：" + "、".join(labels[n] for n in unconfirmed))

        can_next = bool(lines) and (index < len(lines) - 1) and not (
            index >= 0 and unconfirmed
        )
        return {
            "lines": lines,
            "index": index,
            "current": lines[index] if 0 <= index < len(lines) else "",
            "total": len(lines),
            "screens": screens,
            "can_next": can_next,
            "block_reason": "；".join(reasons),
            "unconfirmed": unconfirmed,
            "log": list(_state["log"]),
        }


# ---------------------------------------------------------------------------
# 页面
# ---------------------------------------------------------------------------

@app.get("/")
def controller_page():
    return render_template("controller.html")


@app.get("/screen/<name>")
def screen_page(name):
    if name not in SCREEN_NAMES:
        return Response("未知屏幕", status=404)
    title = "主屏" if name == "main" else "副屏"
    return render_template("screen.html", name=name, title=title)


# ---------------------------------------------------------------------------
# 场控接口
# ---------------------------------------------------------------------------

@app.get("/api/state")
def api_state():
    return jsonify(_public_state())


@app.post("/api/lines")
def api_load_lines():
    """加载台词：文本域按行切分，空行忽略；加载后回到未开播状态。"""
    payload = request.get_json(silent=True) or {}
    raw = payload.get("lines", "")
    if not isinstance(raw, str):
        return jsonify({"ok": False, "error": "lines 必须是字符串"}), 400
    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    if not lines:
        return jsonify({"ok": False, "error": "台词为空"}), 400
    with _lock:
        _state["lines"] = lines
        _state["index"] = -1
        _state["advance_tokens"].clear()
        for sc in _screens.values():
            sc["acked_index"] = None
            sc["awaiting_catchup"] = None
    _log(f"加载台词 {len(lines)} 句")
    for name in SCREEN_NAMES:
        _push(name, {"type": "lines", "total": len(lines)})
    return jsonify({"ok": True, "total": len(lines)})


@app.post("/api/advance")
def api_advance():
    """翻到下一句。

    1. 所有启用的屏都确认当前句后才允许翻页；
    2. 同一 token 的请求只生效一次（幂等），重复请求直接返回当前状态；
    3. 向慢连接推送时走固定上限邮箱，绝不阻塞本接口。
    """
    payload = request.get_json(silent=True) or {}
    token = payload.get("token")
    if not token:
        return jsonify({"ok": False, "error": "缺少翻页令牌 token"}), 400

    with _lock:
        # 幂等：同一句的重复翻页请求不再次生效
        if token in _state["advance_tokens"]:
            _log(f"重复翻页请求（token {str(token)[:8]}）已忽略")
            result = _public_state()
            result["ok"] = True
            result["duplicate"] = True
            return jsonify(result)

        if not _state["lines"]:
            return jsonify({"ok": False, "error": "尚未加载台词"}), 409
        if _state["index"] >= len(_state["lines"]) - 1:
            return jsonify({"ok": False, "error": "已是最后一句"}), 409

        unconfirmed = []
        if _state["index"] >= 0:
            for name, sc in _screens.items():
                if sc["enabled"] and sc["acked_index"] != _state["index"]:
                    unconfirmed.append(name)
        if unconfirmed:
            labels = {"main": "主屏", "sub": "副屏"}
            return jsonify({
                "ok": False,
                "error": "仍有屏幕未确认当前句：" + "、".join(labels[n] for n in unconfirmed),
                "unconfirmed": unconfirmed,
            }), 409

        _state["index"] += 1
        new_index = _state["index"]
        text = _state["lines"][new_index]
        _state["advance_tokens"][token] = new_index
        # 令牌表只保留最近 50 个，防止无限增长
        if len(_state["advance_tokens"]) > 50:
            for old_token in list(_state["advance_tokens"])[:-50]:
                _state["advance_tokens"].pop(old_token, None)

        for sc in _screens.values():
            sc["acked_index"] = None
            sc["awaiting_catchup"] = None

    _log(f"翻到第 {new_index + 1} 句")
    for name in SCREEN_NAMES:
        _push(name, {"type": "line", "index": new_index, "text": text})

    result = _public_state()
    result["ok"] = True
    result["duplicate"] = False
    return jsonify(result)


@app.post("/api/screen/<name>/disable")
def api_disable(name):
    """停用副屏（主屏不可停用），停用后主屏可继续单屏播放。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    if name == "main":
        return jsonify({"ok": False, "error": "主屏不可停用"}), 400
    with _lock:
        sc = _screens[name]
        if not sc["enabled"]:
            return jsonify({"ok": True, "note": "副屏本已停用"})
        sc["enabled"] = False
        sc["epoch"] += 1  # 世代推进：停用前在途的回报全部作废
        sc["awaiting_catchup"] = None
        sc["acked_index"] = None
        mb = sc["mailbox"]
        if mb is not None:
            mb.purge_lines()  # 停用期间不保留任何待发字幕
    _log("副屏已停用，进入单屏模式")
    _push(name, {"type": "disabled"})
    return jsonify({"ok": True})


@app.post("/api/screen/<name>/enable")
def api_enable(name):
    """重新启用副屏：若在线则补播当前句并等待复接确认，确认追上才恢复双屏。

    停用期间产生的字幕不补发：当前连接邮箱里的待发字幕已在停用时清空、
    停用期间也不会再入队，因此这里只补“当前句”。
    """
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    if name == "main":
        return jsonify({"ok": False, "error": "主屏始终启用"}), 400
    with _lock:
        sc = _screens[name]
        if sc["enabled"]:
            return jsonify({"ok": True, "note": "副屏本已启用"})
        sc["enabled"] = True
        sc["epoch"] += 1  # 新世代：停用期间晚到的旧世代回报一律不认
        sc["acked_index"] = None
        if sc["conn"] is not None and _state["index"] >= 0:
            # 连接已在线（含停用期间保持着的连接）：补推当前句并等待追上确认
            sc["awaiting_catchup"] = _state["index"]
            event = {
                "type": "line",
                "index": _state["index"],
                "text": _state["lines"][_state["index"]],
            }
        else:
            event = None
    _log("副屏重新启用，等待复接确认" if event else "副屏重新启用，等待上线")
    if event is not None:
        _push(name, event)
    return jsonify({"ok": True})


@app.post("/api/screen/<name>/cancel-reconnect")
def api_cancel_reconnect(name):
    """取消复接：复接未确认时，停用该屏并断开其当前连接，继续单屏播放。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    payload = request.get_json(silent=True) or {}
    conn = payload.get("conn")
    with _lock:
        sc = _screens[name]
        if conn != sc["conn"]:
            return jsonify({"ok": False, "error": "连接已过期，取消无效"}), 409
        if sc["awaiting_catchup"] is None:
            return jsonify({"ok": False, "error": "当前没有待确认的复接"}), 409
        sc["enabled"] = False
        sc["epoch"] += 1
        sc["awaiting_catchup"] = None
        sc["acked_index"] = None
        mb = sc["mailbox"]
    _log("副屏复接已取消，继续单屏播放")
    if mb is not None:
        mb.close()  # 同时释放该连接积压
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# 屏幕接口：SSE 流、回报、断开
# ---------------------------------------------------------------------------

@app.get("/api/stream/<name>")
def api_stream(name):
    if name not in SCREEN_NAMES:
        return Response("未知屏幕", status=404)

    conn = uuid.uuid4().hex
    mb = Mailbox(MAX_PENDING_LINES)

    with _lock:
        sc = _screens[name]
        old_mb = sc["mailbox"]
        sc["conn"] = conn
        sc["mailbox"] = mb
        sc["epoch"] += 1  # 新连接即新世代，旧连接在途回报全部作废
        sc["acked_index"] = None
        # 已有正在播放的句子时，新连接先拿到当前句；停用态下只作展示，
        # 不参与确认，真正的补播确认由 enable 接口发起
        sc["awaiting_catchup"] = _state["index"] if _state["index"] >= 0 else None
        hello = {
            "type": "hello",
            "conn": conn,
            "epoch": sc["epoch"],
            "index": _state["index"],
            "lines": list(_state["lines"]),
            "enabled": sc["enabled"],
        }
    if old_mb is not None:
        old_mb.close()  # 顶替旧连接：立即释放旧连接的全部积压
    mb.put_nowait(hello)
    _log(f"{'主屏' if name == 'main' else '副屏'}已连接（{conn[:8]}）"
         + ("，进入复接确认" if hello["index"] >= 0 else ""))

    def generate():
        try:
            while True:
                try:
                    event = mb.get(timeout=5)
                except queue.Empty:
                    yield ": ping\n\n"  # 心跳：维持代理/浏览器连接，并及时暴露断连
                    continue
                if event.get("type") == "close":
                    return
                yield f"event: {event['type']}\ndata: {json.dumps(event)}\n\n"
        finally:
            with _lock:
                cur = _screens[name]
                if cur["conn"] == conn:  # 旧连接的清理不影响新连接
                    cur["conn"] = None
                    cur["mailbox"] = None
                    cur["acked_index"] = None
                    cur["awaiting_catchup"] = None
            _log(f"{'主屏' if name == 'main' else '副屏'}连接断开（{conn[:8]}）")

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/screen/<name>/ack")
def api_ack(name):
    """屏幕回报“已显示某句”。

    必须同时满足才计入，否则一律拒绝：
    1. 回报带回的连接世代 epoch 与当前世代一致——停用/启用/换连接前发出、
       晚到的回报即使句下标相同也不算（最先校验，与当前启用状态无关）；
    2. 屏幕处于启用状态；
    3. 连接 id 与当前有效连接一致（旧连接回报不算）；
    4. 回报的句下标等于当前句（旧句回报不算）。
    """
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    payload = request.get_json(silent=True) or {}
    conn = payload.get("conn")
    epoch = payload.get("epoch")
    index = payload.get("index")
    if not isinstance(index, int):
        return jsonify({"ok": False, "error": "index 必须是整数"}), 400

    with _lock:
        sc = _screens[name]
        # 世代最先校验：停用前发出、晚到的回报即使句下标相同也一律不认，
        # 与屏幕当前是否已停用无关
        if not isinstance(epoch, int) or epoch != sc["epoch"]:
            return jsonify({"ok": False, "error": "回报来自旧的连接世代，不计入"}), 409
        if not sc["enabled"]:
            return jsonify({"ok": False, "error": "该屏幕已停用"}), 409
        if conn != sc["conn"] or sc["conn"] is None:
            return jsonify({"ok": False, "error": "回报来自旧连接，不计入"}), 409
        if index != _state["index"]:
            return jsonify({"ok": False, "error": "回报的是旧句，不计入"}), 409

        catching_up = sc["awaiting_catchup"] == index
        sc["acked_index"] = index
        sc["awaiting_catchup"] = None
    label = "主屏" if name == "main" else "副屏"
    if catching_up:
        _log(f"{label}已确认追上第 {index + 1} 句，恢复双屏同步")
    else:
        _log(f"{label}已显示第 {index + 1} 句")
    return jsonify({"ok": True, "catching_up": catching_up})


@app.post("/api/screen/<name>/disconnect")
def api_disconnect(name):
    """页面关闭时用 sendBeacon 主动告知下线。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    payload = request.get_json(silent=True) or {}
    conn = payload.get("conn")
    with _lock:
        sc = _screens[name]
        if conn != sc["conn"]:
            return jsonify({"ok": True, "note": "旧连接，忽略"})
        mb = sc["mailbox"]
        sc["conn"] = None
        sc["mailbox"] = None
        sc["acked_index"] = None
        sc["awaiting_catchup"] = None
    if mb is not None:
        mb.close()  # 释放该连接的全部积压
    _log(f"{'主屏' if name == 'main' else '副屏'}主动下线（{str(conn)[:8]}）")
    return jsonify({"ok": True})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, threaded=True)

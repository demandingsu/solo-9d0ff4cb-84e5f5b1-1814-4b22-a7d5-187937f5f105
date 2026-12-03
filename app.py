"""双屏台词场控系统。

- 场控页（/）：粘贴台词、翻页、查看两块屏的确认状态、停用/复接副屏。
- 主屏（/screen/main）与副屏（/screen/sub）：SSE 长连接接收当前句，换句后自动回报。
- 所有状态保存在单进程内存中，依赖线程锁保护；Docker 中以单 worker 运行。
"""

import queue
import threading
import uuid
from datetime import datetime

from flask import Flask, jsonify, render_template, request, Response

app = Flask(__name__)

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
        "queue": None,            # SSE 推送队列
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
    """向某块屏的 SSE 队列推送事件。"""
    with _lock:
        q = _screens[screen_name]["queue"]
    if q is not None:
        q.put(event)


def _screen_payload(name, sc):
    """组装单块屏对外可见的状态。"""
    index = _state["index"]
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
        "acked_index": sc["acked_index"],
        "awaiting_catchup": sc["awaiting_catchup"],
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
    2. 同一 token 的请求只生效一次（幂等），重复请求直接返回当前状态。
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
        sc["awaiting_catchup"] = None
        sc["acked_index"] = None
    _log("副屏已停用，进入单屏模式")
    _push(name, {"type": "disabled"})
    return jsonify({"ok": True})


@app.post("/api/screen/<name>/enable")
def api_enable(name):
    """重新启用副屏：若在线则进入复接确认，确认追上后才恢复双屏。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    if name == "main":
        return jsonify({"ok": False, "error": "主屏始终启用"}), 400
    with _lock:
        sc = _screens[name]
        if sc["enabled"]:
            return jsonify({"ok": True, "note": "副屏本已启用"})
        sc["enabled"] = True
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
        sc["awaiting_catchup"] = None
        sc["acked_index"] = None
        q = sc["queue"]
    _log("副屏复接已取消，继续单屏播放")
    if q is not None:
        q.put({"type": "close"})
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# 屏幕接口：SSE 流、回报、断开
# ---------------------------------------------------------------------------

@app.get("/api/stream/<name>")
def api_stream(name):
    if name not in SCREEN_NAMES:
        return Response("未知屏幕", status=404)

    conn = uuid.uuid4().hex
    q = queue.Queue()

    with _lock:
        sc = _screens[name]
        old_q = sc["queue"]
        sc["conn"] = conn
        sc["queue"] = q
        sc["acked_index"] = None
        # 已有正在播放的句子时，新连接（即便处于停用态）都先拿到当前句，
        # 启用后由 enable 接口再补推并进入复接确认
        sc["awaiting_catchup"] = _state["index"] if _state["index"] >= 0 else None
        hello = {
            "type": "hello",
            "conn": conn,
            "index": _state["index"],
            "lines": list(_state["lines"]),
            "enabled": sc["enabled"],
        }
    if old_q is not None:
        old_q.put({"type": "close"})  # 顶替旧连接
    q.put(hello)
    _log(f"{'主屏' if name == 'main' else '副屏'}已连接（{conn[:8]}）"
         + ("，进入复接确认" if hello["index"] >= 0 else ""))

    def generate():
        try:
            while True:
                try:
                    event = q.get(timeout=5)
                except queue.Empty:
                    yield ": ping\n\n"  # 心跳：维持代理/浏览器连接，并及时暴露断连
                    continue
                if event.get("type") == "close":
                    return
                import json
                yield f"event: {event['type']}\ndata: {json.dumps(event)}\n\n"
        finally:
            with _lock:
                cur = _screens[name]
                if cur["conn"] == conn:  # 旧连接的清理不影响新连接
                    cur["conn"] = None
                    cur["queue"] = None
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

    仅当连接 id 与当前有效连接一致、且回报的句下标等于当前句时才计入；
    旧连接或旧句的回报一律拒绝。
    """
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    payload = request.get_json(silent=True) or {}
    conn = payload.get("conn")
    index = payload.get("index")
    if not isinstance(index, int):
        return jsonify({"ok": False, "error": "index 必须是整数"}), 400

    with _lock:
        sc = _screens[name]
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
        q = sc["queue"]
        sc["conn"] = None
        sc["queue"] = None
        sc["acked_index"] = None
        sc["awaiting_catchup"] = None
    if q is not None:
        q.put({"type": "close"})
    _log(f"{'主屏' if name == 'main' else '副屏'}主动下线（{str(conn)[:8]}）")
    return jsonify({"ok": True})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, threaded=True)

#!/usr/bin/env python3
"""端到端冒烟测试：通过真实 HTTP + SSE 演练双屏场控全部关键流程。

用法：先启动服务（python app.py），再运行 python tests/smoke_test.py
仅使用标准库。
"""
import json
import threading
import time
import urllib.request
import urllib.error

BASE = "http://127.0.0.1:8000"
PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def http(method, path, body=None, expect=200):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read().decode())
        if e.code == expect:
            return e.code, payload
        raise AssertionError(f"{path} 期望 {expect} 实际 {e.code}: {payload}")


class SSEClient(threading.Thread):
    """最小 SSE 客户端：持续读取事件放入列表。"""

    def __init__(self, name):
        super().__init__(daemon=True)
        self.name_ = name
        self.events = []
        self.closed = threading.Event()
        self._resp = None

    def run(self):
        req = urllib.request.Request(f"{BASE}/api/stream/{self.name_}")
        self._resp = urllib.request.urlopen(req, timeout=20)
        try:
            event_type = None
            for raw in self._resp:
                line = raw.decode().strip()
                if line.startswith("event:"):
                    event_type = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    data = json.loads(line.split(":", 1)[1].strip())
                    data["_event"] = event_type
                    self.events.append(data)
                elif line == "":
                    event_type = None
        except Exception:
            pass  # 对端关闭时 urllib 可能抛异常，等同于流结束
        finally:
            self.closed.set()

    def hello(self):
        deadline = time.time() + 5
        while time.time() < deadline:
            for ev in self.events:
                if ev["_event"] == "hello":
                    return ev
            time.sleep(0.05)
        raise AssertionError("未收到 hello")

    def latest_line(self):
        lines = [ev for ev in self.events if ev["_event"] == "line"]
        return lines[-1] if lines else None

    def stop(self):
        # 模拟浏览器 beforeunload：先告知服务端下线，再关流
        try:
            hello = self.hello()
            http("POST", f"/api/screen/{self.name_}/disconnect",
                 {"conn": hello["conn"]})
        except Exception:
            pass
        try:
            self._resp.close()
        except Exception:
            pass
        self.closed.wait(timeout=3)

    def wait_event(self, event_type, timeout=5):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if any(ev["_event"] == event_type for ev in self.events):
                return True
            time.sleep(0.05)
        return False

    def ack(self, index):
        """以当前连接世代回报某句。"""
        return http("POST", f"/api/screen/{self.name_}/ack",
                    {"conn": self.hello()["conn"],
                     "epoch": self.hello()["epoch"],
                     "index": index})

    def raw_ack(self, index, conn=None, epoch=None, expect=409):
        """可篡改字段的回报，用于负向测试（默认期望 409 拒绝）。"""
        h = self.hello()
        return http("POST", f"/api/screen/{self.name_}/ack",
                    {"conn": h["conn"] if conn is None else conn,
                     "epoch": h["epoch"] if epoch is None else epoch,
                     "index": index}, expect=expect)


def wait_state(predicate, timeout=5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, last = http("GET", "/api/state")
        if predicate(last):
            return last
        time.sleep(0.1)
    raise AssertionError(f"状态等待超时: {json.dumps(last, ensure_ascii=False)}")


def screen_state(state, name):
    return next(s for s in state["screens"] if s["name"] == name)


def main():
    print("① 页面可访问")
    for path in ("/", "/screen/main", "/screen/sub"):
        with urllib.request.urlopen(BASE + path, timeout=5) as resp:
            check(f"GET {path} -> 200", resp.status == 200)

    print("② 加载台词")
    status, data = http("POST", "/api/lines",
                        {"lines": "第一句：开场\n第二句：推进\n第三句：高潮\n第四句：谢幕"})
    check("加载 4 句台词", status == 200 and data["total"] == 4, str(data))

    print("③ 两块屏建立 SSE 连接并收到 hello")
    main_scr, sub_scr = SSEClient("main"), SSEClient("sub")
    main_scr.start(); sub_scr.start()
    time.sleep(0.6)
    main_hello, sub_hello = main_scr.hello(), sub_scr.hello()
    check("主屏 hello index=-1", main_hello["index"] == -1)
    check("副屏 hello index=-1", sub_hello["index"] == -1)
    state = wait_state(lambda s: all(sc["online"] for sc in s["screens"]))
    check("场控看到两块屏在线",
          screen_state(state, "main")["online"] and screen_state(state, "sub")["online"])

    print("④ 翻到第 1 句，两块屏收到并回报")
    token1 = "token-line-1"
    status, data = http("POST", "/api/advance", {"token": token1})
    check("翻页成功", status == 200 and data["index"] == 0 and not data["duplicate"])
    time.sleep(0.4)
    check("主屏收到第 1 句推送", main_scr.latest_line()["index"] == 0)
    check("副屏收到第 1 句推送", sub_scr.latest_line()["index"] == 0)
    main_scr.ack(0)
    sub_scr.ack(0)
    state = wait_state(lambda s: all(
        sc["status"] == "synced" for sc in s["screens"]))
    check("两块屏均 synced 且可翻页",
          all(sc["status"] == "synced" for sc in state["screens"]) and state["can_next"])

    print("⑤ 翻页幂等：同一 token 只生效一次")
    status, data = http("POST", "/api/advance", {"token": token1})
    check("重复 token 返回 duplicate 且 index 不变",
          status == 200 and data["duplicate"] is True and data["index"] == 0, str(data))

    print("⑥ 未全部确认时禁止翻页")
    http("POST", "/api/advance", {"token": "token-line-2"})
    main_scr.ack(1)
    state = wait_state(lambda s: screen_state(s, "main")["status"] == "synced"
                       and screen_state(s, "sub")["status"] == "waiting")
    check("副屏 waiting 时主屏已 synced",
          screen_state(state, "sub")["status"] == "waiting")
    check("场控看到未确认名单含副屏", state["unconfirmed"] == ["sub"])
    status, data = http("POST", "/api/advance", {"token": "token-line-3"}, expect=409)
    check("翻页被拒绝(409)", status == 409 and "未确认" in data["error"], str(data))
    sub_scr.ack(1)
    state = wait_state(lambda s: s["can_next"])
    check("副屏确认后恢复可翻页", state["can_next"])

    print("⑦ 旧连接/旧句的回报不算")
    status, data = main_scr.raw_ack(0, conn="deadbeef-old-conn", )
    check("旧连接回报被拒", status == 409 and "旧连接" in data["error"], str(data))
    status, data = sub_scr.raw_ack(0)
    check("旧句回报被拒", status == 409 and "旧句" in data["error"], str(data))

    print("⑧ 副屏掉线 -> 停用 -> 主屏单屏继续播")
    sub_scr.stop()
    state = wait_state(lambda s: not screen_state(s, "sub")["online"])
    check("副屏掉线后场控显示离线", screen_state(state, "sub")["status"] == "offline")
    status, data = http("POST", "/api/advance", {"token": "token-line-3"}, expect=409)
    check("副屏离线但未停用时翻页仍被拦", status == 409 and "副屏" in data["error"], str(data))
    http("POST", "/api/screen/sub/disable")
    state = wait_state(lambda s: not screen_state(s, "sub")["enabled"])
    check("副屏已停用", screen_state(state, "sub")["status"] == "disabled")
    status, data = http("POST", "/api/advance", {"token": "token-line-3b"})
    check("停用后主屏单屏翻页成功", status == 200 and data["index"] == 2, str(data))
    main_scr.ack(2)
    state = wait_state(lambda s: s["can_next"])
    check("主屏确认后单屏模式可继续翻页", state["can_next"])

    print("⑨ 副屏复接：直接显示当前句，确认追上才恢复双屏")
    http("POST", "/api/screen/sub/enable")
    sub2 = SSEClient("sub")
    sub2.start()
    hello2 = sub2.hello()
    check("复接 hello 直接带当前句 index=2", hello2["index"] == 2)
    # 当前句可由 hello 直接携带，或由启用接口补推一条 line 事件，二者皆可
    got_current = (hello2["index"] == 2
                   or (sub2.wait_event("line") and sub2.latest_line()["index"] == 2))
    check("复接即拿到正在播放的第 3 句", got_current)
    state = wait_state(lambda s: screen_state(s, "sub")["status"] == "catching_up")
    check("副屏复接中状态 catching_up",
          screen_state(state, "sub")["status"] == "catching_up")
    check("复接未确认前双屏翻页被拦", state["can_next"] is False)
    status, data = http("POST", "/api/advance", {"token": "token-blocked"}, expect=409)
    check("拦截原因含副屏", "副屏" in data["error"], str(data))
    sub2.ack(2)
    state = wait_state(lambda s: all(
        sc["status"] == "synced" for sc in s["screens"] if sc["enabled"]))
    check("确认追上后双屏均 synced",
          screen_state(state, "main")["status"] == "synced"
          and screen_state(state, "sub")["status"] == "synced")
    check("双屏恢复且可翻页", state["can_next"])

    print("⑩ 取消复接：继续单屏播放")
    sub2.stop()
    wait_state(lambda s: not screen_state(s, "sub")["online"])
    http("POST", "/api/screen/sub/disable")
    http("POST", "/api/screen/sub/enable")
    sub3 = SSEClient("sub")
    sub3.start()
    hello3 = sub3.hello()
    wait_state(lambda s: screen_state(s, "sub")["status"] == "catching_up")
    # 旧连接 id 取消无效
    status, data = http("POST", "/api/screen/sub/cancel-reconnect",
                        {"conn": hello2["conn"]}, expect=409)
    check("旧连接取消复接被拒", status == 409 and "过期" in data["error"], str(data))
    status, _ = http("POST", "/api/screen/sub/cancel-reconnect",
                     {"conn": hello3["conn"]})
    check("当前连接取消复接成功", status == 200)
    check("副屏 SSE 被服务端关闭", sub3.closed.wait(timeout=5))
    state = wait_state(lambda s: screen_state(s, "sub")["status"] == "disabled")
    check("副屏回到停用状态", screen_state(state, "sub")["status"] == "disabled")
    status, data = http("POST", "/api/advance", {"token": "token-line-4"})
    check("取消后主屏继续单屏翻到第 4 句", status == 200 and data["index"] == 3, str(data))
    main_scr.ack(3)

    print("⑪ 末句保护与主屏保护")
    state = wait_state(lambda s: s["can_next"] is False)
    status, data = http("POST", "/api/advance", {"token": "token-end"}, expect=409)
    check("最后一句后翻页被拒", status == 409 and "最后一句" in data["error"], str(data))
    status, data = http("POST", "/api/screen/main/disable", expect=400)
    check("主屏不可停用", status == 400, str(data))

    print("⑫ 新连接顶替旧连接，旧连接回报失效")
    http("POST", "/api/screen/sub/enable")
    sub4 = SSEClient("sub")
    sub4.start()
    hello4 = sub4.hello()
    time.sleep(0.3)
    sub5 = SSEClient("sub")  # 同屏第二个连接顶替前者
    sub5.start()
    hello5 = sub5.hello()
    check("旧 SSE 被顶替关闭", sub4.closed.wait(timeout=5))
    status, data = http("POST", "/api/screen/sub/ack",
                        {"conn": hello4["conn"], "epoch": hello4["epoch"],
                         "index": 3}, expect=409)
    check("被顶替连接的回报被拒（旧世代/旧连接）",
          status == 409 and ("旧连接" in data["error"] or "旧的连接世代" in data["error"]),
          str(data))
    status, _ = sub5.ack(3)
    check("新连接回报成功", status == 200)

    print("⑬ 硬掉线（不发下线通知）：服务端靠心跳识别离线")
    import socket
    # 原始 socket 直接建 SSE 连接并读取 hello，然后单方面丢弃，模拟断网/崩溃
    sock = socket.create_connection(("127.0.0.1", 8000), timeout=10)
    sock.sendall(b"GET /api/stream/sub HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
    buf = b""
    while b"event: hello" not in buf:
        buf += sock.recv(4096)
    hello_line = [ln for ln in buf.decode(errors="replace").splitlines()
                  if ln.startswith("data:")][0]
    hard_hello = json.loads(hello_line.split(":", 1)[1].strip())
    hard_conn = hard_hello["conn"]
    hard_epoch = hard_hello["epoch"]
    sock.close()  # 不调用 disconnect，直接断
    state = wait_state(lambda s: not screen_state(s, "sub")["online"], timeout=15)
    check("无下线通知也能检测到副屏离线",
          not screen_state(state, "sub")["online"]
          and screen_state(state, "sub")["conn"] is None)
    status, data = http("POST", "/api/screen/sub/ack",
                        {"conn": hard_conn, "epoch": hard_epoch,
                         "index": 3}, expect=409)
    check("硬掉线连接的回报被拒", status == 409 and "旧连接" in data["error"], str(data))

    main_scr.stop(); sub5.stop()
    print(f"\n结果：通过 {PASS} 项，失败 {FAIL} 项")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""端到端测试：副屏慢读/停用/复接/顶替的新规则（真实 HTTP + SSE）。

覆盖：
A. 副屏连接在但不读取（模拟网络卡住）：待发字幕有固定上限，场控不阻塞，
   场控台仍可停用副屏并继续单屏播放；
B. 停用前发出、晚到的回报即便句序相同也拒绝（连接世代 epoch 校验）；
C. 恢复读取：仍停用显示待机；重新启用只补播当前句、跳过停用期间字幕，
   副屏确认补播后才恢复双屏翻句；
D. 新页面顶替副屏：旧连接积压被释放、旧连接退出，新页可播放与回报。

用法：先启动服务（python app.py），再运行 python3 -I tests/test_backlog_e2e.py
仅依赖标准库。
"""
import http.client
import json
import socket
import threading
import time
import urllib.request
import urllib.error

BASE = "127.0.0.1"
PORT = 8000
PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def api_call(method, path, body=None, expect=200):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"http://{BASE}:{PORT}{path}", data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read().decode())
        if e.code == expect:
            return e.code, payload
        raise AssertionError(f"{path} 期望 {expect} 实际 {e.code}: {payload}")


def get_state():
    with urllib.request.urlopen(f"http://{BASE}:{PORT}/api/state", timeout=5) as r:
        return json.loads(r.read().decode())


def wait_state(predicate, timeout=10):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = get_state()
        if predicate(last):
            return last
        time.sleep(0.1)
    raise AssertionError(f"状态等待超时: {json.dumps(last, ensure_ascii=False)}")


def screen_state(state, name):
    return next(s for s in state["screens"] if s["name"] == name)


def _read_one_hello(sock):
    """从原始 socket 只读到第一个 hello 事件，之后不再 recv（模拟彻底不读）。"""
    buf = b""
    while b"event: hello" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise AssertionError("连接在 hello 前关闭")
        buf += chunk
    data_line = [ln for ln in buf.decode(errors="replace").splitlines()
                 if ln.startswith("data:")][0]
    return json.loads(data_line.split(":", 1)[1].strip())


class RawSSE:
    """原始 socket SSE 客户端：可随时“卡住不读”，模拟副屏网络停住。"""

    def __init__(self, name):
        self.name = name
        self.sock = socket.create_connection((BASE, PORT), timeout=10)
        self.sock.sendall(
            f"GET /api/stream/{name} HTTP/1.1\r\nHost: {BASE}\r\n\r\n".encode())
        self._buf = b""
        self.events = []
        self.closed = threading.Event()
        self._lock = threading.Lock()
        self._reader = threading.Thread(target=self._run, daemon=True)
        self._reader.start()
        self.hello = self._wait_hello()

    def _run(self):
        try:
            while True:
                chunk = self.sock.recv(8192)
                if not chunk:
                    break
                with self._lock:
                    self._buf += chunk
                    self._parse()
        except OSError:
            pass
        finally:
            self.closed.set()

    def _parse(self):
        event_type = None
        while b"\n\n" in self._buf:
            raw, self._buf = self._buf.split(b"\n\n", 1)
            for line in raw.decode(errors="replace").splitlines():
                if line.startswith("event:"):
                    event_type = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    data = json.loads(line.split(":", 1)[1].strip())
                    data["_event"] = event_type
                    self.events.append(data)

    def _wait_hello(self):
        deadline = time.time() + 5
        while time.time() < deadline:
            with self._lock:
                for ev in self.events:
                    if ev["_event"] == "hello":
                        return ev
            time.sleep(0.05)
        raise AssertionError("未收到 hello")

    def line_indexes(self):
        with self._lock:
            return [ev["index"] for ev in self.events if ev["_event"] == "line"]

    def wait_event(self, event_type, timeout=5):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                if any(ev["_event"] == event_type for ev in self.events):
                    return True
            time.sleep(0.05)
        return False

    def ack(self, index, epoch=None, conn=None, expect=409):
        return api_call("POST", f"/api/screen/{self.name}/ack", {
            "conn": self.hello["conn"] if conn is None else conn,
            "epoch": self.hello["epoch"] if epoch is None else epoch,
            "index": index,
        }, expect=expect)

    def close_hard(self):
        try:
            self.sock.close()
        except OSError:
            pass


class NormalSSE:
    """正常读取的 SSE 客户端（后台线程持续读），用于顶替后的新页面。"""

    def __init__(self, name):
        self.name = name
        self.conn = http.client.HTTPConnection(BASE, PORT, timeout=10)
        self.conn.request("GET", f"/api/stream/{name}")
        self.resp = self.conn.getresponse()
        self.events = []
        self.closed = threading.Event()
        self._reader = threading.Thread(target=self._run, daemon=True)
        self._reader.start()
        self.hello = self._wait_hello()

    def _run(self):
        try:
            event_type = None
            for raw in self.resp:
                line = raw.decode().strip()
                if line.startswith("event:"):
                    event_type = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    data = json.loads(line.split(":", 1)[1].strip())
                    data["_event"] = event_type
                    self.events.append(data)
        except Exception:
            pass
        finally:
            self.closed.set()

    def _wait_hello(self):
        deadline = time.time() + 5
        while time.time() < deadline:
            for ev in self.events:
                if ev["_event"] == "hello":
                    return ev
            time.sleep(0.05)
        raise AssertionError("未收到 hello")

    def line_indexes(self):
        return [ev["index"] for ev in self.events if ev["_event"] == "line"]

    def latest_epoch(self):
        # 启用/停用会推进世代，以收到的最后一个事件携带的 epoch 为准
        epochs = [ev["epoch"] for ev in self.events if "epoch" in ev]
        return epochs[-1] if epochs else self.hello["epoch"]

    def wait_event(self, event_type, timeout=5):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if any(ev["_event"] == event_type for ev in self.events):
                return True
            time.sleep(0.05)
        return False

    def ack(self, index):
        return api_call("POST", f"/api/screen/{self.name}/ack", {
            "conn": self.hello["conn"], "epoch": self.latest_epoch(),
            "index": index})

    def ack_expect(self, index, expect):
        return api_call("POST", f"/api/screen/{self.name}/ack", {
            "conn": self.hello["conn"], "epoch": self.latest_epoch(),
            "index": index}, expect=expect)

    def stop(self):
        try:
            api_call("POST", f"/api/screen/{self.name}/disconnect",
                 {"conn": self.hello["conn"]})
        except Exception:
            pass
        try:
            self.conn.close()
        except Exception:
            pass
        self.closed.wait(timeout=3)


def advance(token):
    return api_call("POST", "/api/advance", {"token": token})


def main():
    print("准备：加载 16 句台词，主屏正常连接、副屏用“会卡住”的连接")
    api_call("POST", "/api/lines",
         {"lines": "\n".join(f"第{i}句台词" for i in range(1, 17))})
    main_scr = NormalSSE("main")
    stuck = RawSSE("sub")
    wait_state(lambda s: all(sc["online"] for sc in s["screens"]))

    print("A. 副屏网络卡住：积压固定上限，场控不阻塞，可停用并单屏续播")
    # 第 1 句：双屏各收一条
    advance("A-1")
    main_scr.ack(0)
    # 副屏“卡住”：它的 reader 仍在内核缓冲，但我们按它不会处理来演练；
    # 服务端只在连接写失败时才判离线，这里连接保持在线
    state = wait_state(lambda s: screen_state(s, "sub")["status"] == "waiting")
    check("副屏在线但未确认", screen_state(state, "sub")["online"])

    # 停用副屏（场控在副屏读得慢时仍可操作）
    t0 = time.monotonic()
    status, _ = api_call("POST", "/api/screen/sub/disable")
    check("副屏停用接口立即返回（不被慢连接阻塞）",
          status == 200 and time.monotonic() - t0 < 2.0)
    disabled_epoch = stuck.hello["epoch"]
    state = get_state()
    check("停用后副屏状态 disabled",
          screen_state(state, "sub")["status"] == "disabled")
    check("停用即清掉待发字幕，积压为 0",
          screen_state(state, "sub")["pending_lines"] == 0)

    # 停用期间主屏连续翻 12 句（index 1..12）：副屏不应再排字幕
    t0 = time.monotonic()
    for i in range(1, 13):
        status, data = advance(f"A-line-{i}")
        assert status == 200, data
        main_scr.ack(i)
    check("停用后主屏连续翻 12 句全部成功且接口不阻塞",
          time.monotonic() - t0 < 5.0)
    state = get_state()
    check("停用期间副屏待发字幕始终为 0（不再给停用屏排队）",
          screen_state(state, "sub")["pending_lines"] == 0)
    check("主屏已播到第 13 句", state["index"] == 12)

    print("B. 停用前发出的回报晚到：句序相同也拒绝")
    # 用停用时的旧 epoch、旧 conn 回报当前句 index=12
    status, data = stuck.ack(12, epoch=disabled_epoch, conn=stuck.hello["conn"])
    check("旧世代回报被 409 拒绝", status == 409, str(data))
    check("拒绝原因为连接世代过期", "世代" in data["error"], str(data))
    # 缺少 epoch 字段同样拒绝
    status, data = api_call("POST", "/api/screen/sub/ack",
                        {"conn": stuck.hello["conn"], "index": 12}, expect=409)
    check("不带 epoch 的回报被拒", status == 409 and "世代" in data["error"], str(data))
    # 伪造一个更大的 epoch 也不行
    status, data = stuck.ack(12, epoch=disabled_epoch + 100)
    check("伪造世代的回报被拒", status == 409 and "世代" in data["error"], str(data))

    print("C. 恢复读取：仍停用显示待机；重新启用只补当前句，确认后才恢复双屏")
    # 卡住的连接恢复读取：应先收到 disabled 事件，且没有停用期间的字幕
    check("副屏收到停用事件", stuck.wait_event("disabled"))
    time.sleep(0.5)  # 给 reader 一点时间排空内核缓冲
    indexes = stuck.line_indexes()
    check("停用期间的字幕没有补进旧连接（最多只有第 1 句）",
          all(i <= 0 for i in indexes), str(indexes))

    # 重新启用：只补播当前句（index=12），跳过停用期间 1..11
    t0 = time.monotonic()
    status, _ = api_call("POST", "/api/screen/sub/enable")
    check("启用接口立即返回", status == 200 and time.monotonic() - t0 < 2.0)
    state = wait_state(lambda s: screen_state(s, "sub")["status"] == "catching_up")
    sub_sc = screen_state(state, "sub")
    check("副屏进入 catching_up，待追上句=当前第 13 句",
          sub_sc["awaiting_catchup"] == 12 and state["index"] == 12)
    check("复接未确认前双屏翻页被拦", state["can_next"] is False)
    status, data = api_call("POST", "/api/advance", {"token": "A-blocked"}, expect=409)
    check("拦截返回 409 且点名副屏", status == 409 and "副屏" in data["error"], str(data))

    # 旧连接恢复后应只看到补播的当前句，停用期间句子被跳过
    deadline = time.time() + 5
    while time.time() < deadline and 12 not in stuck.line_indexes():
        time.sleep(0.05)
    check("旧连接只补收到当前句 index=12", stuck.line_indexes().count(12) == 1,
          str(stuck.line_indexes()))
    check("补播里不含停用期间的 index 1..11",
          not any(1 <= i <= 11 for i in stuck.line_indexes()),
          str(stuck.line_indexes()))

    print("D. 新页面顶替副屏：释放旧连接积压，旧连接退出，新页可播可回报")
    new_page = NormalSSE("sub")
    check("旧连接被服务端关闭", stuck.closed.wait(timeout=5))
    check("新页面 hello 直接带当前句 index=12", new_page.hello["index"] == 12)
    state = wait_state(lambda s: screen_state(s, "sub")["status"] == "catching_up")
    check("新页面在线并处于复接确认",
          screen_state(state, "sub")["online"]
          and screen_state(state, "sub")["awaiting_catchup"] == 12)
    # 旧连接在退出后的回报仍然无效
    status, data = stuck.ack(12)
    check("已退出旧连接的回报被拒", status == 409, str(data))

    # 新页面确认这次补播，才恢复双屏翻句
    status, data = new_page.ack(12)
    check("新页面补播回报成功", status == 200 and data.get("catching_up") is True, str(data))
    state = wait_state(lambda s: all(
        sc["status"] == "synced" for sc in s["screens"] if sc["enabled"]))
    check("双屏均 synced、恢复可翻页", state["can_next"])

    # 顶替后继续双屏播放第 14 句，新页面收到并回报
    status, data = advance("A-line-14")
    check("恢复双屏后翻页成功", status == 200 and data["index"] == 13, str(data))
    check("新页面收到第 14 句推送",
          new_page.wait_event("line") and 13 in new_page.line_indexes())
    main_scr.ack(13)
    status, data = new_page.ack(13)
    check("新页面第 14 句回报成功", status == 200, str(data))
    state = wait_state(lambda s: s["can_next"])
    check("双屏确认后再次可翻页", state["can_next"])

    print("E. 在线慢读取：待发字幕封顶固定上限，场控不阻塞；顶替即释放积压")
    # 重置成 20 句台词；主屏用正常连接，副屏先用普通连接确认第 1 句
    api_call("POST", "/api/lines",
         {"lines": "\n".join(f"积压测试第{i}句" for i in range(1, 21))})
    new_page.stop()
    main_scr2 = NormalSSE("main")
    warmup = NormalSSE("sub")
    cap = screen_state(get_state(), "sub")["max_pending_lines"]
    check("服务端对外暴露固定上限 8", cap == 8)

    advance("E-1")
    main_scr2.ack(0)
    warmup.ack(0)
    wait_state(lambda s: all(sc["status"] == "synced"
                             for sc in s["screens"] if sc["enabled"]))
    warmup.stop()
    wait_state(lambda s: not screen_state(s, "sub")["online"])

    # 停用副屏，主屏单屏连翻 cap+4 句到 index=cap+4
    api_call("POST", "/api/screen/sub/disable")
    for i in range(1, cap + 5):
        status, data = advance(f"E-line-{i}")
        assert status == 200, data
        main_scr2.ack(i)
    state = get_state()
    check("单屏连翻期间副屏不排队，积压为 0",
          screen_state(state, "sub")["pending_lines"] == 0)
    check("主屏已播到第 13 句（index=12）", state["index"] == cap + 4)

    # 小接收缓冲的原始 socket：启用副屏后建立连接（hello 即带当前句并进入
    # catching_up），只读掉 hello，之后把接收缓冲填满并停止 recv，
    # 服务端再次写入时 Mailbox 开始积压，可稳定观测在线封顶
    api_call("POST", "/api/screen/sub/enable")
    dead = socket.create_connection((BASE, PORT), timeout=10)
    try:
        dead.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256)
    except OSError:
        pass
    dead.sendall(b"GET /api/stream/sub HTTP/1.1\r\nHost: sub\r\n\r\n")
    dead_hello = _read_one_hello(dead)  # 只读 hello，之后停止 recv
    check("不读连接的 hello 直接带当前句", dead_hello["index"] == cap + 4)
    state = wait_state(lambda s: screen_state(s, "sub")["status"] == "catching_up")
    check("不读连接在线且处于复接确认",
          screen_state(state, "sub")["online"]
          and screen_state(state, "sub")["awaiting_catchup"] == cap + 4)

    # 反复停用/启用：每次启用补 1 条当前句、停用清空。无论内核 TCP 缓冲
    # 排空快慢，服务端在线待发字幕在任何时刻都不得超过固定上限；
    # “超限即顶掉最旧字幕”的封顶行为本身由 tests/test_mailbox.py 确定性覆盖
    peak = 0
    for i in range(cap + 3):
        t0 = time.monotonic()
        api_call("POST", "/api/screen/sub/disable")
        api_call("POST", "/api/screen/sub/enable")
        assert time.monotonic() - t0 < 2.0
        time.sleep(0.1)  # 等服务端把事件写进邮箱/网卡
        peak = max(peak, screen_state(get_state(), "sub")["pending_lines"])
    check(f"不读连接的在线待发字幕从未超过上限（peak={peak}, cap={cap}）",
          peak <= cap, f"peak={peak}")

    # 该连接建立后的世代已经多次推进：用建连时的旧世代回报必须拒绝
    status, data = api_call("POST", "/api/screen/sub/ack",
                            {"conn": dead_hello["conn"], "epoch": dead_hello["epoch"],
                             "index": cap + 4}, expect=409)
    check("不读连接的旧世代回报被拒", status == 409 and "世代" in data["error"],
          str(data))
    dead.close()

    # 新页面顶替：旧连接（含其积压）被关闭释放，新页面拿到干净邮箱
    fresh = NormalSSE("sub")
    check("新页面 hello 直接带当前句 index=12", fresh.hello["index"] == cap + 4)
    state = wait_state(lambda s: screen_state(s, "sub")["online"])
    check("新页面待发字幕从 0 起步（旧积压已释放）",
          screen_state(state, "sub")["pending_lines"] <= 1)
    # 新页面建立时副屏为启用态、处于复接确认，直接确认补播即恢复双屏
    status, data = fresh.ack(cap + 4)
    check("新页面补播回报成功", status == 200 and data.get("catching_up") is True,
          str(data))
    state = wait_state(lambda s: s["can_next"])
    check("确认补播后恢复双屏可翻页", state["can_next"])

    main_scr2.stop()
    fresh.stop()
    print(f"\n结果：通过 {PASS} 项，失败 {FAIL} 项")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())

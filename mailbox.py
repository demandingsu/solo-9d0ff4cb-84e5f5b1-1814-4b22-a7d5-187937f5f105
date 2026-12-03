"""单条 SSE 连接的事件邮箱：固定容量，慢连接永远拖不垮场控线程。

设计要点：
- 容量固定（``max_pending_lines + 控制位``）。待发字幕（``line`` 事件）达到
  上限后，新字幕顶掉最旧的一条字幕，``put_line`` 立即返回、绝不阻塞；
- 控制事件（停用 ``disabled``、台词更新 ``lines``、关闭 ``close``）不可丢弃：
  入队前清掉待发字幕，并合并同类旧控制事件，保证控制事件永远有位置；
- ``close()`` 清空全部积压并放入关闭事件，读取端立刻结束——新页面顶替
  旧连接时，旧连接占用的积压内存随即释放。
"""

import queue


class Mailbox:
    def __init__(self, max_pending_lines):
        # 队列容量即字幕上限。控制事件入队前会先清掉待发字幕并合并同类事件，
        # 因此控制事件永远能腾出位置，不会被字幕挤掉
        self._q = queue.Queue(maxsize=max_pending_lines)
        self.max_pending_lines = max_pending_lines

    # -- 字幕事件 ----------------------------------------------------------
    def put_line(self, event):
        """入队一条字幕事件。

        队列满时丢弃最旧的一条字幕再入队。返回 True 表示发生了丢弃。
        非阻塞：控制事件会被合并、字幕有固定上限，因此这里不会无限等待。
        """
        try:
            self._q.put_nowait(event)
            return False
        except queue.Full:
            pass

        drained = []
        dropped = False
        while True:
            try:
                ev = self._q.get_nowait()
            except queue.Empty:
                break
            if not dropped and ev.get("type") == "line":
                dropped = True  # 顶掉最旧的一条待发字幕
            else:
                drained.append(ev)
        for ev in drained:  # 控制事件原样放回
            self._q.put_nowait(ev)
        self._q.put_nowait(event)  # 至少腾出了一个字幕位
        return dropped

    # -- 控制事件 ----------------------------------------------------------
    def put_control(self, event):
        """入队控制事件：先清掉待发字幕，并合并同类型旧控制事件。"""
        kept = []
        try:
            while True:
                ev = self._q.get_nowait()
                # 字幕全部丢弃；同类控制事件以最新一条为准
                if ev.get("type") not in ("line", event.get("type")):
                    kept.append(ev)
        except queue.Empty:
            pass
        for ev in kept:
            self._q.put_nowait(ev)
        self._q.put_nowait(event)

    def purge_lines(self):
        """丢弃队列中全部待发字幕（停用连接时调用）。"""
        kept = []
        try:
            while True:
                ev = self._q.get_nowait()
                if ev.get("type") != "line":
                    kept.append(ev)
        except queue.Empty:
            pass
        for ev in kept:
            self._q.put_nowait(ev)

    # -- 读取 / 关闭 / 观测 ------------------------------------------------
    def get(self, timeout=None):
        return self._q.get(timeout=timeout)

    def put_nowait(self, event):
        """立即可入队的事件（如建连后的第一条 hello）。"""
        self._q.put_nowait(event)

    def close(self):
        """释放全部积压并通知读取端退出。幂等。"""
        with self._q.mutex:
            self._q.queue.clear()
        try:
            self._q.put_nowait({"type": "close"})
        except queue.Full:  # pragma: no cover - 清空后不可能满
            pass

    def pending_lines(self):
        """当前待发字幕条数。"""
        with self._q.mutex:
            return sum(1 for ev in self._q.queue if ev.get("type") == "line")

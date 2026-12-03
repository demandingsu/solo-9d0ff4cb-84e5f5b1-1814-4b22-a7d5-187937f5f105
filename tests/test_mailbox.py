#!/usr/bin/env python3
"""Mailbox 单元测试：验证固定上限、丢弃策略、控制事件优先与积压释放。

用法：python3 -I tests/test_mailbox.py
仅依赖标准库，从仓库根目录或 tests 目录运行均可。
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mailbox import Mailbox  # noqa: E402

PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def line(i):
    return {"type": "line", "index": i, "text": f"第{i}句"}


def main():
    cap = 8
    print("① 未达上限：全部保留")
    mb = Mailbox(cap)
    for i in range(cap):
        dropped = mb.put_line(line(i))
        check(f"第 {i + 1} 条入队未触发丢弃", dropped is False)
    check("待发字幕计数等于上限", mb.pending_lines() == cap)

    print("② 超过上限：新字幕顶掉最旧字幕，且绝不阻塞")
    start = time.monotonic()
    for i in range(cap, cap + 5):
        dropped = mb.put_line(line(i))
        check(f"第 {i + 1} 条入队返回已丢弃", dropped is True)
    elapsed = time.monotonic() - start
    check("连续超限入队立即返回（不阻塞）", elapsed < 1.0, f"耗时 {elapsed:.3f}s")
    check("待发字幕始终不超过固定上限", mb.pending_lines() == cap)
    queued = [mb.get() for _ in range(cap)]
    check("最旧字幕已被顶掉，保留最新 8 条",
          [ev["index"] for ev in queued] == list(range(5, 13)),
          str([ev["index"] for ev in queued]))

    print("③ 控制事件不可丢弃：清掉待发字幕并合并同类控制事件")
    mb = Mailbox(cap)
    for i in range(cap + 3):
        mb.put_line(line(i))
    check("预置积压达到上限", mb.pending_lines() == cap)
    mb.put_control({"type": "disabled"})
    check("停用控制事件入队后字幕积压清零", mb.pending_lines() == 0)
    ev = mb.get()
    check("读取端拿到停用事件", ev["type"] == "disabled")

    mb.put_control({"type": "lines", "total": 3})
    mb.put_control({"type": "lines", "total": 4})  # 同类合并
    ev = mb.get()
    check("同类控制事件只保留最新一条", ev["type"] == "lines" and ev["total"] == 4,
          str(ev))
    check("合并后队列已空", mb.pending_lines() == 0)

    print("④ 控制事件优先且非阻塞：队列被字幕占满时仍可入队")
    mb = Mailbox(cap)
    for i in range(cap):
        mb.put_line(line(i))
    start = time.monotonic()
    mb.put_control({"type": "close"})
    check("满队列下控制事件立即入队", time.monotonic() - start < 1.0)
    check("close 先挤掉全部字幕", mb.pending_lines() == 0)
    check("读取端拿到 close", mb.get()["type"] == "close")

    print("⑤ purge_lines 只清字幕，控制事件保留")
    mb = Mailbox(cap)
    mb.put_control({"type": "lines", "total": 2})
    for i in range(3):
        mb.put_line(line(i))
    mb.purge_lines()
    check("purge 后无待发字幕", mb.pending_lines() == 0)
    check("控制事件仍在队列中", mb.get()["type"] == "lines")

    print("⑥ close 释放全部积压且幂等")
    mb = Mailbox(cap)
    for i in range(cap):
        mb.put_line(line(i))
    mb.put_control({"type": "disabled"})
    mb.close()
    check("close 后队列只剩关闭事件", mb.pending_lines() == 0 and mb.get()["type"] == "close")
    mb.close()  # 幂等，不抛异常
    check("重复 close 幂等", True)

    print("⑦ 控制事件与字幕混合：停用事件先清空字幕，后续字幕不超上限")
    mb = Mailbox(cap)
    for i in range(cap):
        mb.put_line(line(i))
    mb.put_control({"type": "disabled"})
    check("停用事件入队即清掉全部待发字幕", mb.pending_lines() == 0)
    mb.put_line(line(99))
    events = [mb.get(), mb.get()]
    check("先收到停用事件，再收到后续字幕，停用事件未被顶掉",
          events[0]["type"] == "disabled" and events[1]["index"] == 99, str(events))
    check("待发字幕仍不超过固定上限", mb.pending_lines() <= cap)

    print(f"\n结果：通过 {PASS} 项，失败 {FAIL} 项")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())

# 双屏台词场控系统

场控把台词一行一句贴进场控页，演出时点「下一句」，主屏与副屏同时播放同一句。
每块屏换句后自动回报，场控可实时看到哪块屏还没确认；所有启用的屏都确认当前句后
才允许翻页，且同一句的翻页请求只生效一次。副屏掉线可停用后由主屏单屏继续播，
复接时副屏直接显示正在播放的一句，确认追上才恢复双屏；复接未成可取消，继续单屏播。

## 页面

| 地址 | 用途 |
| --- | --- |
| `/` | 场控台：粘贴/加载台词、翻页、屏幕确认状态、停用/启用/取消复接、事件日志 |
| `/screen/main` | 主屏显示页（不可停用） |
| `/screen/sub` | 副屏显示页（可停用、复接、取消复接） |

## 启动方式

### Docker Compose（演示推荐）

```bash
docker compose up --build
# 浏览器打开
#   http://localhost:8000/            场控台
#   http://localhost:8000/screen/main 主屏
#   http://localhost:8000/screen/sub  副屏
```

容器以单 worker + 16 线程的 gunicorn 运行（状态在内存中，必须单进程；
SSE 长连接由线程承载，`--timeout 0` 避免长连接被 worker 超时杀掉）。

### 本地直接运行

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python app.py        # 监听 0.0.0.0:8000
```

## 关键规则与对应实现

- **同句翻页只生效一次**：场控每次翻页生成一个 token，后端 `advance_tokens`
  记录已生效令牌；重复 token 返回 `duplicate: true` 且句下标不变
  （`POST /api/advance`）。
- **全部确认才可翻页**：启用中的屏 `acked_index` 必须等于当前句下标，否则
  `/api/advance` 返回 409 并给出未确认屏名单；场控台按钮同步禁用并显示原因。
- **旧连接/旧句回报不算**：回报必须同时匹配当前连接 id 与当前句下标，否则
  409 拒绝（`POST /api/screen/<name>/ack`）。新 SSE 连接会顶替并关闭旧连接。
- **副屏掉线可停用**：副屏 SSE 断开（页面关闭 beacon 或心跳写失败）后状态变
  `offline`；场控停用后进入单屏模式，主屏可继续翻页（主屏不可停用）。
- **复接**：副屏重新启用/重连时，hello 事件直接携带正在播放的句子并立即渲染、
  回报；确认前状态为 `catching_up`，期间双屏翻页仍被拦，确认后才恢复 `synced`。
- **取消复接**：场控可对正在 `catching_up` 的连接取消，副屏被停用且其 SSE 被
  服务端关闭，演出继续以单屏进行；用旧连接 id 取消会被拒绝。
- **断连检测**：屏幕页 `beforeunload` 用 `sendBeacon` 主动下线；异常断网时
  服务端 5 秒 SSE 心跳写入失败后也会识别离线。

## 状态机（单块屏）

```
offline ──SSE 连上──▶ waiting/catching_up ──ack 当前句──▶ synced
  ▲                        │                                 │
  └────── SSE 断开 ────────┴──────────── 翻页后回到 waiting ──┘
enabled=false 时为 disabled（不参与翻页确认）
```

## 测试

`tests/smoke_test.py` 是仅用标准库的端到端测试，通过真实 HTTP + SSE 演练
13 组场景（加载、双屏确认、幂等翻页、旧连接/旧句回报、掉线停用、单屏播放、
复接追上、取消复接、硬掉线心跳检测、连接顶替等）：

```bash
.venv/bin/python app.py &           # 先起服务
.venv/bin/python -I tests/smoke_test.py
```

## 已知限制

- 状态保存在单进程内存中：重启进程会丢失台词与连接状态，且不可多 worker 横向扩展。
- 没有鉴权，适用于可信内网演出环境。
```

FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py mailbox.py ./
COPY templates ./templates

# gunicorn 会在 HOME 下建控制套接字目录；固定到可写的工作目录
ENV HOME=/app

# 单 worker + 多线程：内存状态只能单进程，SSE 长连接需要线程承载
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "1", "--threads", "16", "--timeout", "0", "app:app"]

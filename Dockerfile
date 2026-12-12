# TSStore —— 纯 Python 标准库实现的本地时序存储，无外部数据库、无第三方依赖。
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    TSSTORE_DATA_DIR=/data \
    TSSTORE_HOST=0.0.0.0 \
    TSSTORE_PORT=8080

WORKDIR /app

# 仅拷贝运行所需包（测试/脚本不进镜像）
COPY tsstore /app/tsstore

RUN mkdir -p /data && python -m tsstore.cli --version

EXPOSE 8080

# 数据盘：WAL、segments、snapshots、meta 全部落在 /data
VOLUME ["/data"]

HEALTHCHECK --interval=5s --timeout=3s --start-period=2s --retries=12 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=3).status==200 else 1)"

# 默认启动 API 服务；可用 compose run 覆盖为 fixture / recover / state 等子命令
ENTRYPOINT ["python", "-m", "tsstore.cli"]
CMD ["serve"]

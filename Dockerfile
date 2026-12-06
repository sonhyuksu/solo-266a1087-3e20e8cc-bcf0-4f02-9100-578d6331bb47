FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DATA_DIR=/data

WORKDIR /app

# 先装依赖，利用 Docker 层缓存。
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 应用代码与随仓库提供的示例/核对脚本。
COPY app ./app
COPY examples ./examples
COPY tests ./tests

# 本地卷挂载点（docker-compose 使用命名卷 tftp-data）。
RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8000/tcp 69/udp

HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=5 \
    CMD python -c "import urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3); sys.exit(0 if r.status==200 else 1)"

# 单进程同时提供 FastAPI(HTTP 8000) 与 TFTP(UDP 69，在 lifespan 内启动)。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

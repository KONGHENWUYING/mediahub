# MediaHub 资源库 · 在线接口（TVBox / 影视仓 / OK影视 通用）
# 适配 Render / 任意支持 Dockerfile 的平台：监听 $PORT（默认 7860）

FROM python:3.11-slim

WORKDIR /app

# 中文字体（用于服务器端生成标题封面 /cover.png）
RUN apt-get update && apt-get install -y --no-install-recommends fonts-wqy-zenhei \
    && rm -rf /var/lib/apt/lists/*

# 依赖（requests + pillow）
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 代码
COPY mediahub_zhetian.py mediahub_host.py .

ENV PORT=7860
EXPOSE 7860

CMD ["sh", "-c", "python mediahub_host.py --port ${PORT:-7860} --spider mediahub_zhetian"]

# MediaHub 资源库 · 在线接口（TVBox / 影视仓 / OK影视 通用）
# 用于 Hugging Face Spaces（Docker 类型）等免费托管。
# 应用必须监听 7860 端口（HF 代理约定），公网地址形如 https://<user>-<space>.hf.space

FROM python:3.11-slim

WORKDIR /app

# 依赖（仅 requests；爬虫 mediahub_zhetian.py 带 urllib 兜底，无 requests 也能跑）
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 代码
COPY mediahub_zhetian.py mediahub_host.py .

# 预热 spider jar（启动时下载并缓存，避免第一次配置请求才下载）
RUN python -c "import mediahub_host, importlib.util,sys; mediahub_host.SPIDER=mediahub_host._load_spider('mediahub_zhetian'); mediahub_host.get_spider_jar()"

ENV PORT=7860
EXPOSE 7860

CMD ["sh", "-c", "python mediahub_host.py --port ${PORT:-7860} --spider mediahub_zhetian"]

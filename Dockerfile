FROM python:3.11-slim
WORKDIR /app
ENV PORT=7860 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY mediahub_host.py mediahub_zhetian.py mediahub_fast.py posters.json snapshots.json ./
EXPOSE 7860
CMD ["sh", "-c", "exec python mediahub_fast.py --host 0.0.0.0 --port ${PORT:-7860} --spider mediahub_zhetian"]

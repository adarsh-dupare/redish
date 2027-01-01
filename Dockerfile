FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml README.md ./
COPY redish ./redish

RUN pip install --no-cache-dir .

EXPOSE 6379
VOLUME ["/data"]

CMD ["redish", "--host", "0.0.0.0", "--port", "6379", "--aof", "/data/redish.aof"]

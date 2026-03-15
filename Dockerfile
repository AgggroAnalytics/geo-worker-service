# syntax=docker/dockerfile:1
FROM python:3.13-slim

WORKDIR /app

COPY pyproject.toml uv.lock* ./
RUN pip install uv && uv sync --frozen --no-dev 2>/dev/null || uv sync --no-dev

COPY . .
RUN uv sync --frozen --no-dev 2>/dev/null || uv sync --no-dev

ENV PYTHONUNBUFFERED=1
CMD ["uv", "run", "python", "main.py"]

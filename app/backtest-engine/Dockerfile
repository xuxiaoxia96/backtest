FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml .
RUN pip install --no-cache-dir .

COPY . .

ENV LOG_LEVEL=INFO
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["backtest-engine"]

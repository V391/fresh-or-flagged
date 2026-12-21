FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ /app/src/
COPY tests/ /app/tests/
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
WORKDIR /app/src

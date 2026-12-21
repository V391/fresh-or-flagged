FROM python:3.13-slim
RUN pip install --no-cache-dir duckdb==2.0.1 matplotlib==3.11.2 pytz
WORKDIR /work
CMD ["python", "src/analyse.py"]

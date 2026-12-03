FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir cassandra-driver==3.29.2
COPY scripts/migrate.py .
COPY migrations/ migrations/
CMD ["python", "-u", "migrate.py"]

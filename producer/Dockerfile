FROM python:3.12-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/producer.py .
COPY schemas/ schemas/
CMD ["python", "-u", "producer.py", "--scenario", "demo"]

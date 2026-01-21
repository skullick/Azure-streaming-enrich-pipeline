FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir kafka-python

COPY producer.py .

ENV PYTHONUNBUFFERED=1

CMD ["python", "producer.py"]

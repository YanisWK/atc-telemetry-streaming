FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY atc_producer ./atc_producer
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "atc_producer"]

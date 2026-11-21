FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py .

# Logs sin buffer: se ven en vivo e intercalados entre contenedores.
ENV PYTHONUNBUFFERED=1

CMD ["python", "worker.py"]

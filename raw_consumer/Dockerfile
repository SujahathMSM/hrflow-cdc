FROM python:3.12.13-slim-bookworm

WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY models.py worker.py ./

USER 10001:10001
CMD ["python", "-u", "worker.py"]
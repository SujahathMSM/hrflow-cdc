FROM python:3.12.13-slim-bookworm

WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY api.py leave_worker.py model_api.py sql_guard.py ./

USER 10001:10001
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]
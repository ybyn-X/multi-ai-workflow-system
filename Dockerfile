FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY engine/ engine/
COPY config/ config/
COPY shared/ shared/
COPY workflows/ workflows/
COPY scripts/ scripts/
RUN pip install --no-cache-dir ".[postgres]"
EXPOSE 8000
CMD ["sh", "-c", "python scripts/seed_sample_db.py && exec python -m uvicorn engine.server:app --host 0.0.0.0 --port 8000"]

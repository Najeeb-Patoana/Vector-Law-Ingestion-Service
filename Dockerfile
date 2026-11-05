FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Asia/Karachi

WORKDIR /app

RUN useradd --create-home --uid 10001 appuser

COPY vector_law_ingestion/requirements.txt ./requirements.txt
RUN pip install -r requirements.txt

COPY vector_law_ingestion/ ./vector_law_ingestion/
RUN chown -R appuser:appuser /app

USER appuser
STOPSIGNAL SIGTERM
CMD ["python", "-m", "vector_law_ingestion", "--scheduled"]
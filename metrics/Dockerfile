FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY core/requirements.txt core/requirements.txt
COPY metrics/requirements.txt metrics/requirements.txt
RUN pip install --no-cache-dir -r metrics/requirements.txt
COPY core core
COPY schemas schemas
COPY metrics metrics
CMD ["python", "-m", "metrics.main"]
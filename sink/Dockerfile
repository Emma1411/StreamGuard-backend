FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY core/requirements.txt core/requirements.txt
COPY sink/requirements.txt sink/requirements.txt
RUN pip install --no-cache-dir -r sink/requirements.txt
COPY core core
COPY schemas schemas
COPY sink sink
CMD ["python", "-m", "sink.main"]
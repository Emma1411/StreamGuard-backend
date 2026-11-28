FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY core/requirements.txt core/requirements.txt
RUN pip install --no-cache-dir -r core/requirements.txt
COPY core core
COPY schemas schemas
COPY scripts scripts
CMD ["python", "-m", "scripts.init_infra"]
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY core/requirements.txt core/requirements.txt
COPY validator/requirements.txt validator/requirements.txt
RUN pip install --no-cache-dir -r validator/requirements.txt
COPY core core
COPY schemas schemas
COPY validator validator
CMD ["python", "-m", "validator.main"]
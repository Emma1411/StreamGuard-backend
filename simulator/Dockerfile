FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY core/requirements.txt core/requirements.txt
COPY simulator/requirements.txt simulator/requirements.txt
RUN pip install --no-cache-dir -r simulator/requirements.txt
COPY core core
COPY schemas schemas
COPY simulator simulator
CMD ["python", "-m", "simulator", "run", "--rate", "500", "--duration", "600"]
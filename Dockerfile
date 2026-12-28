FROM python:3.13-slim
WORKDIR /app
COPY pyproject.toml ./
COPY jobqueue ./jobqueue
RUN pip install --no-cache-dir .
COPY examples ./examples
RUN useradd --system app
USER app
CMD ["uvicorn", "jobqueue.api:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]

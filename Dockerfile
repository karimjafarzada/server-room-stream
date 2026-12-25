FROM python:3.12-slim-bookworm
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN python -m pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
COPY stream/ stream/
COPY sql/ sql/
COPY tests/ tests/
COPY pyproject.toml .
CMD ["python", "-m", "stream.consumer"]

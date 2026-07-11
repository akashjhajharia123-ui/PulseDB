FROM python:3.12-slim
RUN useradd -m app
WORKDIR /app
COPY backend/pyproject.toml .
RUN pip install --no-cache-dir .
COPY backend/app app
USER app
CMD ["uvicorn","app.main:app","--host","0.0.0.0","--port","8000"]

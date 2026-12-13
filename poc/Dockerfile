FROM python:3.12-slim
RUN pip install --no-cache-dir fastapi==0.115.6 uvicorn==0.32.1 uvloop==0.21.0 "redis==5.2.1" httpx==0.28.1 pikepdf==9.4.2
WORKDIR /app
COPY *.py /app/

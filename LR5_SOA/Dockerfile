FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
ARG APP_MODULE=app.gateway:app
ENV APP_MODULE=${APP_MODULE}
CMD ["sh","-c","uvicorn ${APP_MODULE} --host 0.0.0.0 --port 8000"]

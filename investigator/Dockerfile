FROM node:22-alpine AS ui
WORKDIR /ui
COPY web/package*.json .
RUN npm ci --no-audit
COPY web/ .
RUN npm run build && cp index.html style.css dist/
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py runbooks.json ./
COPY --from=ui /ui/dist/ static/
USER 10001
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]

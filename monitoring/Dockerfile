FROM python:3.11-slim
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 prometheus-client==0.21.1
WORKDIR /code
COPY metrics.py .
CMD ["python", "metrics.py"]

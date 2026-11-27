FROM python:3.12-slim
WORKDIR /work
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ src/
COPY sql/ sql/
CMD ["python", "src/pipeline.py", "--rows", "40000", "--parquet", "--s3"]

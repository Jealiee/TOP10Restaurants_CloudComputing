FROM python:3.10-slim

RUN apt-get update && apt-get install -y default-jre procps curl

RUN groupadd -g 1000 hadoopgroup && \
    useradd -u 1000 -g 1000 -m hadoop

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY server.py .
COPY client.py .
COPY spark.py .
COPY yelp-pipeline.jar .

EXPOSE 5000

CMD ["python", "server.py"]

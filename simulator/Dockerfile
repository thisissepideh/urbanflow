# Build from the repo root:  docker build -f simulator/Dockerfile -t urbanflow-simulator .
FROM python:3.12-slim

WORKDIR /app
COPY simulator/requirements.txt simulator/requirements.txt
RUN pip install --no-cache-dir -r simulator/requirements.txt

COPY simulator/ simulator/
COPY data/Tehran_Streets_By_District.csv data/Tehran_Streets_By_District.csv

WORKDIR /app/simulator
ENTRYPOINT ["python", "simulator.py"]
CMD ["--bootstrap", "kafka:9092"]

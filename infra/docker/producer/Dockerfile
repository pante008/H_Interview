FROM python:3.11-slim

WORKDIR /opt/skyflow

RUN pip install --no-cache-dir confluent-kafka==2.5.3 python-dotenv==1.0.1

COPY src /opt/skyflow/src
COPY data/sample /opt/skyflow/data/sample

ENV PYTHONPATH=/opt/skyflow/src

CMD ["python", "-m", "skyflow.producers.flight_event_producer"]

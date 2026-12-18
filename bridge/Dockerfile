FROM python:3.11-slim

WORKDIR /opt/bridge
RUN pip install --no-cache-dir paho-mqtt==2.1.0 confluent-kafka==2.6.1
COPY bridge/mqtt_to_kafka.py /opt/bridge/mqtt_to_kafka.py

CMD ["python", "/opt/bridge/mqtt_to_kafka.py", "--mqtt", "mosquitto", "--kafka", "kafka:29092"]
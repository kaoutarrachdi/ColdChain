FROM apache/spark:3.5.1

USER root
COPY jobs/ /opt/jobs/
RUN python3 -m pip install --no-cache-dir numpy==1.24.4

WORKDIR /opt/jobs
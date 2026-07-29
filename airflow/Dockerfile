FROM apache/airflow:2.9.3-python3.11

USER root

# Java is required to run PySpark; wget to fetch the Postgres JDBC driver
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless wget && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Postgres JDBC driver, used by the PySpark job for reads/writes
RUN mkdir -p /opt/jdbc && \
    wget -q -O /opt/jdbc/postgresql-42.7.4.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.4.jar

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV SPARK_CLASSPATH=/opt/jdbc/postgresql-42.7.4.jar

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

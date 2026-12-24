# Flink 1.20.6 + Python + PyFlink + connector. Phiên bản phải khớp docs/02_architecture_design.md.
FROM flink:1.20.6-scala_2.12-java17

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip \
 && ln -sf /usr/bin/python3 /usr/local/bin/python \
 && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir apache-flink==1.20.6 vaderSentiment==3.3.2

ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc-core/3.4.0-1.20/flink-connector-jdbc-core-3.4.0-1.20.jar /opt/flink/lib/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc-postgres/3.4.0-1.20/flink-connector-jdbc-postgres-3.4.0-1.20.jar /opt/flink/lib/
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar /opt/flink/lib/

RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints

FROM python:3.14-slim-bookworm

# Install Java 17 (Required for Spark 4.0) and system utilities
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps \
    curl \
    tini \
    && rm -rf /var/lib/apt/lists/*

# Environment Configuration
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH
ENV PYTHONPATH=$SPARK_HOME/python
# Log4j configuration for structured logging (New in Spark 4.0)
ENV SPARK_NO_DAEMONIZE=true

# Install Spark 4.0 (Preview/Latest)
# Note: In a real scenario, verify the specific URL for 4.0.0 releases.
ARG SPARK_VERSION=4.0.1
RUN curl -L https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz -o spark.tgz && \
    tar -xf spark.tgz && \
    mv spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark && \
    rm spark.tgz

# Install Python Runtime Dependencies for the Server (Executor/Driver)
# These must match what your client expects to serialize.
RUN pip install --no-cache-dir \
    grpcio \
    protobuf \
    pandas \
    pyarrow \
    numpy

WORKDIR /opt/spark
ENTRYPOINT ["/usr/bin/tini", "--"]

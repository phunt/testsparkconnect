# Deep Dive: Apache Spark 4.0 Connect & Jupyter in Cursor

## 1. Executive Summary

The release of Apache Spark 4.0 marks the maturation of Spark Connect, moving it from an experimental feature to the default architectural standard. For the Principal Engineer (IC7), this enables a "Notebook-First" development workflow that was previously fraught with friction.

In the legacy architecture, running PySpark in a local Jupyter notebook required a local JVM, a complex `findspark` setup, and tight coupling between the notebook kernel and the Spark driver. If the driver crashed, the notebook kernel died.

With Spark 4.0 and Spark Connect:
- **The Client is Thin:** Your local environment (Cursor/Jupyter) needs only a lightweight Python library (~1.5MB). No Java/JDK is required on the host.
- **The Server is Remote:** The Spark Driver runs in an isolated Docker container.
- **The Protocol is gRPC:** Plans are serialized and sent over the wire; results are streamed back via Apache Arrow.

This tutorial guides you through setting up a robust, dockerized Spark 4.0 environment on Apple Silicon (M1/M2/M3) and developing interactively using Jupyter Notebooks within Cursor.

## 2. Infrastructure: The Server-Side (Docker)

We will provision a single-node Spark 4.0 cluster running the Spark Connect service. This container acts as the "Server."

### 2.1 Artifact Preparation

Create a directory `spark-connect-lab` and setup the following structure:

```text
spark-connect-lab/
├── docker/
│   └── Dockerfile
├── notebooks/
│   └── tutorial.ipynb
├── requirements.txt
└── docker-compose.yml
```

### 2.2 The ARM64-Native Dockerfile

We use a custom image to ensure we have the necessary dependencies for Spark 4.0 and Python UDFs.

**File:** `docker/Dockerfile`

```dockerfile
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

# Install Spark 4.0.1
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
```

### 2.3 Docker Compose

We expose port 15002 (gRPC) and 4040 (UI).

**File:** `docker-compose.yml`

```yaml
services:
  spark-connect:
    build:
      context: .
      dockerfile: docker/Dockerfile
    container_name: spark-4-server
    ports:
      - "15002:15002" # Spark Connect gRPC
      - "4040:4040"   # Spark UI
    environment:
      - SPARK_LOCAL_IP=0.0.0.0
    # Enable Structured Logging (JSON) which is a key Spark 4.0 feature
    command: >
      /opt/spark/sbin/start-connect-server.sh 
      --packages org.apache.spark:spark-connect_2.13:4.0.1
      --conf spark.driver.bindAddress=0.0.0.0
      --conf spark.log.structuredLogging.enabled=true
    volumes:
      - ./data:/opt/spark/data
```

Launch the Server:

```bash
docker-compose up --build -d
```

## 3. Client Setup: The "Thin" Environment

On your local Mac, we will set up a pure Python environment. Note: You do not need to install Java or download Spark binaries on your Mac.

### 3.1 Python Environment

We will use `uv` or `pip` to install the client libraries. Spark 4.0 introduces the `pyspark-client` package (if available) or the standard `pyspark` package with connect extras.

**Important:** The Python version in your local environment MUST match the Python version in the Docker container. PySpark 4.0 enforces strict version matching to prevent serialization issues. In this tutorial, we use Python 3.14 in both environments.

**File:** `requirements.txt`

```text
pyspark==4.0.1
grpcio-tools
grpcio-status
pandas
pyarrow
plotly               # For Spark 4.0 native plotting
jupyterlab
ipykernel
```

Setup Commands:

```bash
# Create venv
python3.14 -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Register kernel for Cursor/VS Code
python -m ipykernel install --user --name=spark-connect-4 --display-name "Python (Spark 4.0 Connect)"
```

### 3.2 Cursor Configuration

1. Open the `spark-connect-lab` folder in Cursor.
2. Install the Jupyter extension if not already present.
3. Open `notebooks/tutorial.ipynb`.
4. In the top right, select the Kernel: **Python (Spark 4.0 Connect)**.

## 4. The Tutorial Notebook: Interactive Engineering

The following content is designed to be copied directly into your `tutorial.ipynb` notebook cells.

### Cell 1: Initialization (The Zero-JVM Handshake)

Connecting to the remote Docker container. Notice the `sc://` protocol.

```python
from pyspark.sql import SparkSession
import os

# sc://localhost:15002 connects to the Docker container
# We explicitly disable local fallback to prove we are using the remote engine
spark = SparkSession.builder \
   .remote("sc://localhost:15002") \
   .getOrCreate()

print(f"Connected to Spark Version: {spark.version}")
# Verify we are in Connect mode (should not have direct JVM access)
try:
    print(spark.sparkContext)
except AttributeError:
    print("Success: Direct SparkContext access is blocked (Expected in Connect Mode)")
```

### Cell 2: Advanced Data Generation & Plan Inspection

Spark 4.0 allows deep inspection of the logical plan before it is sent to the server.

```python
from pyspark.sql.functions import col, rand, when

# Lazy Evaluation: This builds a Protobuf message, not a JVM object
df = spark.range(1000) \
   .withColumn("value", rand() * 100) \
   .withColumn("category", when(col("value") > 50, "High").otherwise("Low"))

# Inspect the Unresolved Logical Plan (Client Side)
# This accesses the internal Protobuf definition that will be sent via gRPC
print("--- Client-Side Protobuf Plan ---")
print(df._plan)
```

### Cell 3: Native Plotting (New in Spark 4.0)

Spark 4.0 adds plotting capabilities directly to the DataFrame API, leveraging plotly on the client side. This moves visualization logic out of the driver and into the client, reducing overhead.

```python
# Create a summary dataframe
summary_df = df.groupBy("category").count()

# In Spark 4.0, we can plot directly without converting to Pandas first
# This uses the 'plotly' backend by default if installed
fig = summary_df.plot.bar(x='category', y='count', title="Category Distribution")
fig.show()
```

### Cell 4: Python Data Source API (The "Killer Feature")

In Spark 4.0, you can define Data Sources in pure Python. The client sends the class definition to the server, where it is pickled and executed by Python workers.

**Task:** Define a synthetic data source that generates data on the server without shipping it from the client.

```python
from pyspark.sql.datasource import DataSource, DataSourceReader
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

class SyntheticSource(DataSource):
    """
    A pure Python Data Source that runs on the Spark Connect Server.
    """
    @classmethod
    def name(cls):
        return "synthetic_data"

    def schema(self):
        # Define schema matching the data being returned
        return StructType([
            StructField("id", StringType(), True),
            StructField("value", IntegerType(), True)
        ])

    def reader(self, schema: StructType):
        return SyntheticReader(schema, self.options)

class SyntheticReader(DataSourceReader):
    def __init__(self, schema, options):
        self.schema = schema
        
    def read(self, partition):
        # This code runs INSIDE the Docker container (Executor)
        # Imports must be inside the method to avoid serialization issues
        import uuid
        import random
        
        for _ in range(5):
            yield (str(uuid.uuid4()), random.randint(0, 100))

# Register the source (this sends the class def to the server)
spark.dataSource.register(SyntheticSource)

# Read from it
print("Reading from custom Python Data Source...")
spark.read.format("synthetic_data").load().show()
```

## 5. Advanced Workflow: Interactive Debugging

One of the massive benefits of Spark Connect + Cursor is the ability to debug Client-Side logic (Plan Generation) separately from Server-Side logic (Execution).

### Exercise: Debugging the Client

In `tutorial.ipynb`, create a new cell:

```python
def build_complex_plan(input_df):
    # Intentionally complex logic
    step1 = input_df.filter(col("value") > 10)
    # Set a breakpoint on the next line in Cursor by clicking the gutter
    step2 = step1.withColumn("adjusted", col("value") * 1.5)
    return step2

final_df = build_complex_plan(df)
final_df.explain()
```

1. In the Cursor top menu, click the "Debug Cell" button (next to the Play button on the cell).
2. Cursor will pause execution at `step2`.
3. **Action:** Inspect the `step1` variable. You can drill down into `step1._plan` to see exactly what Protobuf message has been constructed before it is ever sent to the server. This allows you to catch logical errors in query construction without waiting for a cluster error.

### Exercise: Debugging Server Errors

Spark 4.0 improves error propagation. If the server fails (e.g., OOM or missing file), the gRPC exception contains the full server-side stack trace.

```python
try:
    # Attempt to read a non-existent table to trigger a Server-Side AnalysisException
    spark.read.table("non_existent_table").show()
except Exception as e:
    print("--- Captured Server Error ---")
    # The error message acts as a window into the Docker container logs
    print(e)
```

## 6. Observability: Structured Logging

We enabled `spark.log.structuredLogging.enabled=true` in the Docker Compose file. This is a major 4.0 feature.

**Task:** View the structured logs.

In your terminal (outside the notebook):

```bash
docker logs spark-4-server | grep "ExecutePlan"
```

**Output Analysis:**

You will see JSON-formatted logs instead of plain text.

```json
{
  "ts": "2024-05-20T10:00:00Z",
  "level": "INFO",
  "logger": "org.apache.spark.sql.connect.service.SparkConnectService",
  "msg": "ExecutePlan",
  "context": {
    "user_id": "root",
    "session_id": "...",
    "plan_id": "..."
  }
}
```

This allows you to parse logs programmatically to understand exactly which notebook cell triggered which job on the server.

## 7. Troubleshooting

### Python Version Mismatch

If you encounter an error like:

```
[PYTHON_VERSION_MISMATCH] Python in worker has different version: 3.11 than that in driver: 3.14
```

This means your local Python version doesn't match the Docker container's Python version. To fix:

1. Check your local Python version: `python --version`
2. Update the Dockerfile to use the same Python version (e.g., `FROM python:3.14-slim-bookworm`)
3. Rebuild the Docker container:
   ```bash
   docker-compose down
   docker-compose build --no-cache
   docker-compose up -d
   ```

### Python Data Source Schema Errors

If your custom Python Data Source fails with an `AnalysisException`, ensure that:

1. The `schema()` method returns a proper `StructType` that matches the data you're yielding in the `read()` method
2. The field types match exactly (e.g., if you yield a string, the schema should have `StringType()`)

Example of correct schema definition:

```python
def schema(self):
    return StructType([
        StructField("id", StringType(), True),
        StructField("value", IntegerType(), True)
    ])
```

## 8. Cleaning Up

When finished, simply stop the session. Unlike legacy Spark, this does not kill the server process, it just closes the gRPC session.

```python
spark.stop()
```

To shut down the infrastructure:

```bash
docker-compose down
```

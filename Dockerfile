# ============================================================================
# Orders Pipeline — Dockerfile
# ============================================================================
# Extends the official Apache Airflow image with:
#   - Java (required by PySpark)
#   - Project Python dependencies
#
# Build context: project root
# ============================================================================

FROM apache/airflow:2.9.3-python3.11

# Switch to root to install system packages
USER root

# Install OpenJDK (required by PySpark)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        default-jdk-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME so PySpark can locate the JVM
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Switch back to airflow user for dependency installation
USER airflow

# Install Python dependencies
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Add project source to PYTHONPATH so Airflow tasks can import src/config
ENV PYTHONPATH="/opt/airflow:${PYTHONPATH}"

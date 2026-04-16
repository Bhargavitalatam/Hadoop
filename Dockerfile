FROM bde2020/spark-master:3.0.1-hadoop3.2

LABEL maintainer="antigravity"

# Install Python dependencies and basic tools
RUN apk add --no-cache python3 py3-pip bash curl

# Ensure shared data directory exists
WORKDIR /app
RUN mkdir -p /app/data /app/scripts /app/spark

# Set environment variables for Hadoop
ENV CORE_CONF_fs_defaultFS=hdfs://namenode:9000

# Copy the entrypoint script
COPY scripts/entrypoint.sh /app/scripts/entrypoint.sh
RUN chmod +x /app/scripts/entrypoint.sh

# The container will run the entrypoint script
ENTRYPOINT ["/app/scripts/entrypoint.sh"]

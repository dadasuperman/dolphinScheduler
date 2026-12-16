FROM eclipse-temurin:8-jdk

LABEL maintainer="DolphinScheduler"

ENV DOCKER=true
ENV TZ=Asia/Shanghai
ENV DOLPHINSCHEDULER_HOME=/opt/dolphinscheduler

WORKDIR $DOLPHINSCHEDULER_HOME

# Copy the assembled api-server directory
COPY target/api-server/ ./

# Install required packages
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Expose API port
EXPOSE 12345

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=60s --retries=3 \
  CMD curl -f http://localhost:12345/dolphinscheduler/actuator/health || exit 1

# Start API server
ENTRYPOINT ["bin/start.sh", "api-server"]

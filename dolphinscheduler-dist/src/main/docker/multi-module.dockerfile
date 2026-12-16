FROM eclipse-temurin:8-jdk-jammy

ENV DOCKER=true
ENV TZ=Asia/Shanghai
ENV DOLPHINSCHEDULER_HOME=/opt/dolphinscheduler

# 使用阿里云 Ubuntu 镜像源加速下载
RUN sed -i 's/archive.ubuntu.com/mirrors.aliyun.com/g' /etc/apt/sources.list && \
    sed -i 's/security.ubuntu.com/mirrors.aliyun.com/g' /etc/apt/sources.list || true

RUN apt-get update && \
    apt-get install -y --no-install-recommends sudo r-base python3 python3-pip && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

WORKDIR $DOLPHINSCHEDULER_HOME

# 直接从各个服务模块的 target 目录复制 assembly 输出
# 这些目录由各自的 maven-assembly-plugin 生成
COPY ./dolphinscheduler-api/target/api-server ./api-server
COPY ./dolphinscheduler-worker/target/worker-server ./worker-server
COPY ./dolphinscheduler-master/target/master-server ./master-server

# 复制 UI 构建产物
COPY ./dolphinscheduler-ui/dist ./ui

# 复制公共脚本和配置
COPY ./script ./bin
COPY ./config ./conf

# 复制常用插件 JAR (如果存在)
# 注意: COPY 不支持通配符+错误处理,需要在构建前确保文件存在或使用 RUN
# 这里使用 RUN + cp 的方式,更灵活

RUN mkdir -p ./plugins/alert-plugins \
    && mkdir -p ./plugins/datasource-plugins \
    && mkdir -p ./plugins/task-plugins \
    && mkdir -p ./plugins/storage-plugins

# Datasource Plugins
RUN if ls ./dolphinscheduler-datasource-plugin/dolphinscheduler-datasource-mysql/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-datasource-plugin/dolphinscheduler-datasource-mysql/target/*.jar ./plugins/datasource-plugins/; \
    fi

RUN if ls ./dolphinscheduler-datasource-plugin/dolphinscheduler-datasource-postgresql/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-datasource-plugin/dolphinscheduler-datasource-postgresql/target/*.jar ./plugins/datasource-plugins/; \
    fi

# Task Plugins - Common task types
RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-shell/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-shell/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-sql/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-sql/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-python/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-python/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-http/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-http/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-procedure/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-procedure/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-spark/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-spark/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-flink/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-flink/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-mr/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-mr/target/*.jar ./plugins/task-plugins/; \
    fi

RUN if ls ./dolphinscheduler-task-plugin/dolphinscheduler-task-datax/target/*.jar 1> /dev/null 2>&1; then \
      cp ./dolphinscheduler-task-plugin/dolphinscheduler-task-datax/target/*.jar ./plugins/task-plugins/; \
    fi

# 设置权限
RUN chmod +x ./bin/*.sh 2>/dev/null || true

# EXPOSE 12345 25333
# CMD [ "/bin/bash", "/opt/dolphinscheduler/api-server/bin/start.sh" ]

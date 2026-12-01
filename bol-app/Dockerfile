# Eclipse Temurin 17 JRE on Ubuntu 22.04: the runtime needs no compiler or JDK tools. Pinned by
# index digest; the README ("Build sequence", step 3) states when and how to move the digest
FROM eclipse-temurin:17-jre-jammy@sha256:c6a5dd70fb24f4e07ef88cbda8efb613a5a649a1af071a41de8eaabd1ee6b5da

# The executable jar Maven builds in bol-app/target (classifier exec); its version is named here only
ARG JAR_FILE=target/bol-app-1.0.1-exec.jar

WORKDIR /app

# An unprivileged user (uid and gid 10001) that owns the working directory (SAP JCo writes its
# trace and error files there) and the CSV directory
RUN groupadd --gid 10001 bol \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /app --shell /usr/sbin/nologin bol \
    && mkdir -p /app/csv \
    && chown bol:bol /app /app/csv

# Copy the jar into the container; it stays owned by root and read-only to the user
COPY ${JAR_FILE} /app/bol-app.jar

# SAP's native JCo library
COPY odp/libsapjco3.so /usr/lib/libsapjco3.so

# The application listens on port 8082
EXPOSE 8082

# Liveness reports the application's liveness state; curl ships with the base image and the
# health paths need no credentials
HEALTHCHECK --interval=30s --timeout=5s --start-period=120s --retries=3 \
    CMD curl -fsS -o /dev/null "http://localhost:${BOL_SERVER_PORT:-8082}/actuator/health/liveness" || exit 1

USER 10001:10001

# Heap at 70% of the container memory limit; the rest holds JCo native memory, metaspace and
# thread stacks. Read by the java launcher only; a deployment overrides it by setting
# JDK_JAVA_OPTIONS on the container
ENV JDK_JAVA_OPTIONS="-XX:MaxRAMPercentage=70.0"

ENTRYPOINT ["java", "-jar", "/app/bol-app.jar"]

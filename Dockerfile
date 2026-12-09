FROM apache/spark:3.5.6-python3 AS spark
FROM eclipse-temurin:17-jre-jammy AS java
FROM apache/airflow:2.10.5-python3.11
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark
ENV PATH="/opt/spark/bin:/opt/java/openjdk/bin:${PATH}"
USER root
RUN mkdir -p /lab/data && chown airflow:0 /lab/data && chmod 775 /lab/data
USER airflow

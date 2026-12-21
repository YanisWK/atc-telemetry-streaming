# Image officielle Apache Spark (Java 17, Python 3) + client PostgreSQL pour foreachBatch.
FROM spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /opt/atc
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/opt/atc/spark
# Le code est monté en volume (./spark, ./sql) : pas besoin de reconstruire l'image après une modification.
CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[*]", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", \
     "--conf", "spark.jars.ivy=/opt/ivy", \
     "/opt/atc/spark/stream_job.py"]

# The official image comes without NumPy, and pyspark.ml doesn't start without it.
FROM apache/spark:3.5.0
USER root
RUN pip3 install --no-cache-dir numpy==1.24.4
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
USER spark

# Image de job Spark (PySpark 3.5.0) : MLlib + Structured Streaming + client HBase Thrift.
FROM apache/spark:3.5.0

USER root

ENV PATH=$PATH:/opt/spark/bin
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PIP_NO_CACHE_DIR=1

RUN pip3 install --quiet --upgrade "pip==24.0" \
    && pip3 install --quiet "numpy==1.24.4" "wheel" "thriftpy2==0.4.16" "happybase==1.3.0" \
    && python3 -c "import numpy, happybase, pyspark.ml; print('spark-jobs image OK')"

WORKDIR /app

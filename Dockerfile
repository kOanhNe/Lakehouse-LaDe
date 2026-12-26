FROM apache/spark:3.5.3-python3@sha256:d0f5d63bfbbffdbec08debb4911554ba671a2fa7398374db8db314d80328f576 AS spark
FROM python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYSPARK_PYTHON=python PYTHONDONTWRITEBYTECODE=1
ENV PATH="/opt/java/openjdk/bin:/opt/spark/bin:${PATH}"
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 procps && rm -rf /var/lib/apt/lists/*
COPY requirements.lock /tmp/
RUN python -m pip install --no-cache-dir -r /tmp/requirements.lock && python -m pip check
WORKDIR /work
COPY requirements-prefect.lock /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements-prefect.lock && pip check && python -c "import prefect.server.api.server"
RUN pip install --no-cache-dir importlib-metadata==8.7.1 zipp==3.23.0 && pip check && prefect version

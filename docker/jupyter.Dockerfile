FROM quay.io/jupyter/pyspark-notebook:spark-3.5.3
USER root
RUN pip install --no-cache-dir --no-deps delta-spark==3.3.2
RUN install -d -o "${NB_UID}" -g "${NB_GID}" /home/jovyan/work
WORKDIR /home/jovyan/work
COPY --chown=${NB_UID}:${NB_GID} requirements.txt ./
USER ${NB_UID}
RUN pip install --no-cache-dir -r requirements.txt "prefect>=3.0,<4"
RUN mkdir -p /home/jovyan/.prefect && chmod 700 /home/jovyan/.prefect
ENV PYTHONPATH=/home/jovyan/work:/home/jovyan/work/src:/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip
COPY --chown=${NB_UID}:${NB_GID} src/ ./src/
COPY --chown=${NB_UID}:${NB_GID} scripts/ ./scripts/
COPY --chown=${NB_UID}:${NB_GID} pipeline/ ./pipeline/
COPY --chown=${NB_UID}:${NB_GID} dashboard/ ./dashboard/

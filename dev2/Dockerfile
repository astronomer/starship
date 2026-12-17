ARG RUNTIME_VERSION=13.7.0
FROM astrocrpublic.azurecr.io/astronomer/astro-runtime:${RUNTIME_VERSION}-base

WORKDIR /usr/local/airflow
USER root

COPY dev2/packages.txt .
RUN apt-get update && cat packages.txt | xargs apt-get install -y && \
    rm -rf /var/lib/apt/lists/* && \
    apt-get clean

COPY dev2/requirements.txt .
RUN pip install --no-cache-dir --root-user-action=ignore -r requirements.txt

COPY --chown=astro:astro dist/*.whl /usr/local/airflow/
RUN pip install --no-cache-dir ./*.whl

# Turn on every Starship endpoint that is off by default because it can expose secrets
ENV AIRFLOW__STARSHIP__ENABLE_VARIABLES=True \
    AIRFLOW__STARSHIP__ENABLE_CONNECTIONS=True \
    AIRFLOW__STARSHIP__ENABLE_ENV_VARS=True \
    AIRFLOW__STARSHIP__ENABLE_XCOM=True \
    AIRFLOW__STARSHIP__ENABLE_TASK_LOGS=True

USER astro

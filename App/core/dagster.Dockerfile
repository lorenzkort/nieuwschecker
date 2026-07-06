FROM python:3.12-slim

RUN pip install \
    dagster \
    dagster-graphql \
    dagster-webserver \
    dagster-postgres \
    dagster-docker

ENV DAGSTER_HOME=/opt/dagster/app/spoc_dagster/

RUN mkdir -p $DAGSTER_HOME

WORKDIR $DAGSTER_HOME
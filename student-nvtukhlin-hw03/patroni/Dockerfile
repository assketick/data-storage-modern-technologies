FROM postgres:17-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip python3-venv curl gettext-base \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/patroni-venv \
    && /opt/patroni-venv/bin/pip install --no-cache-dir "patroni[etcd3]==4.1.5" psycopg[binary]

ENV PATH="/opt/patroni-venv/bin:${PATH}"

RUN mkdir -p /home/postgres/data && chown -R postgres:postgres /home/postgres

COPY patroni.yml.tmpl /home/postgres/patroni.yml.tmpl
COPY entrypoint.sh /home/postgres/entrypoint.sh
RUN chown postgres:postgres /home/postgres/patroni.yml.tmpl && chmod +x /home/postgres/entrypoint.sh

USER postgres
WORKDIR /home/postgres
ENTRYPOINT ["/home/postgres/entrypoint.sh"]

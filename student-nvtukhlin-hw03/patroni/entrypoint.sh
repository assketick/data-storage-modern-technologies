#!/usr/bin/env bash
set -eu
mkdir -p /home/postgres/data
chmod 0700 /home/postgres/data
envsubst < /home/postgres/patroni.yml.tmpl > /home/postgres/patroni.yml
exec patroni /home/postgres/patroni.yml

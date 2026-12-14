#!/usr/bin/env bash

set -e

hdfs dfs -mkdir -p /iapd/runs
hdfs dfs -chown -R hdfs:supergroup /iapd/runs
hdfs dfs -chmod 755 /iapd/runs

#!/usr/bin/env bash
set -e
case "$1" in
  namenode)
    mkdir -p /data/name
    [ -d /data/name/current ] || hdfs namenode -format -nonInteractive fraud
    exec hdfs namenode ;;
  datanode)
    mkdir -p /data/data
    exec hdfs datanode ;;
  *) exec "$@" ;;
esac

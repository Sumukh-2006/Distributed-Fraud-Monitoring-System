# HDFS only. The official apache/hadoop image has no ARM build; HDFS itself is plain Java.
FROM debian:bookworm-slim AS fetch
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends curl ca-certificates >/dev/null
RUN set -eux; f=hadoop-3.3.6.tar.gz; \
    curl -sSfL --retry 3 -o /tmp/h.tgz https://dlcdn.apache.org/hadoop/common/hadoop-3.3.6/$f \
      || curl -sSfL --retry 3 -o /tmp/h.tgz https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/$f; \
    curl -sSfL --retry 3 https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/$f.sha512 | grep -oE '[0-9a-f]{128}' > /tmp/sum; \
    echo "$(cat /tmp/sum)  /tmp/h.tgz" | sha512sum -c -; \
    mkdir /hadoop && tar xzf /tmp/h.tgz -C /hadoop --strip-components=1 \
      --exclude='*/share/doc' --exclude='*/share/hadoop/yarn' --exclude='*/share/hadoop/mapreduce' \
      --exclude='*/share/hadoop/tools' --exclude='*/share/hadoop/client' --exclude='*/lib/native'; \
    mkdir -p /hadoop/share/hadoop/yarn /hadoop/share/hadoop/mapreduce  # the start scripts insist on these

FROM debian:bookworm-slim
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends openjdk-17-jre-headless procps >/dev/null \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
COPY --from=fetch /hadoop /opt/hadoop
COPY *.xml /opt/hadoop/etc/hadoop/
COPY start.sh /start.sh
ENV PATH=/opt/hadoop/bin:$PATH HADOOP_HOME=/opt/hadoop JAVA_HOME=/opt/java TZ=UTC
ENTRYPOINT ["bash", "/start.sh"]

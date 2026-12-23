# Image Pig 0.17 + Hadoop client + Python 3 (mapper/reducer Hadoop Streaming).
# La base bde2020/hadoop-base est Debian stretch (archivée) : on pointe apt vers
# archive.debian.org pour installer python3 et ca-certificates.
FROM bde2020/hadoop-base:2.0.0-hadoop3.2.1-java8

ENV PIG_VERSION=0.17.0
ENV PIG_HOME=/opt/pig
ENV PATH=$PATH:$PIG_HOME/bin

RUN printf 'deb http://archive.debian.org/debian stretch main\ndeb http://archive.debian.org/debian-security stretch/updates main\n' > /etc/apt/sources.list \
    && apt-get -o Acquire::Check-Valid-Until=false update -qq \
    && apt-get install -y --no-install-recommends -qq python3 ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://archive.apache.org/dist/pig/pig-${PIG_VERSION}/pig-${PIG_VERSION}.tar.gz -o /tmp/pig.tar.gz \
    && mkdir -p ${PIG_HOME} && tar -xzf /tmp/pig.tar.gz -C ${PIG_HOME} --strip-components=1 \
    && rm /tmp/pig.tar.gz \
    && sed -i 's/^export JAVA_HOME=.*/export JAVA_HOME=${JAVA_HOME}/' ${PIG_HOME}/bin/pig \
    # L'entrypoint bde2020 termine par `exec $@` non quoté : on corrige pour que
    # `bash -lc "..."` transmette bien la commande complète.
    && sed -i 's/^exec \$@$/exec "$@"/' /entrypoint.sh \
    # Debian /etc/profile réinitialise PATH sous `bash -lc` : on réexporte Hadoop/Pig.
    && printf 'export PATH="$PATH:/opt/hadoop-3.2.1/bin:/opt/pig/bin"\n' > /etc/profile.d/hadoop-pig.sh

WORKDIR /app

# Use this graalvm image if we need to use jstack etc
# FROM ghcr.io/graalvm/graalvm-ce:ol8-java11-21.0.0.2
# 2026-11-02: this comment forces a full rebuild on the latest blessed base image (CTM-739).
FROM us.gcr.io/broad-dsp-gcr-public/base/jre:17-debian

EXPOSE 8080
EXPOSE 5050

ENV GIT_HASH $GIT_HASH

RUN mkdir /leonardo
COPY ./leonardo*.jar /leonardo

# Install https://github.com/apangin/jattach to get access to JDK tools
RUN apt-get update && \
    apt-get install jattach

# Copy Terra-docker-versions-candidate.json from bucket into docker root
RUN curl -fsSL -o /terra-docker-versions-candidate.json \
    https://storage.googleapis.com/terra-docker-image-documentation/terra-docker-versions-candidate.json

# Add Leonardo as a service (it will start when the container starts)
# 1. "Exec" form of CMD necessary to avoid `sh` stripping environment variables with periods in them,
#    used for Lightbend config
# 2. $JAVA_OPTS and filesystem like /leonardo/leonardo*.jar both necessary as long as Leonardo runs on
#    Kubernetes without foundation (firecloud-develop requires former, old chart requires latter)
# We use the "exec" form but call `bash` to accomplish both 1 and 2
CMD ["/bin/bash", "-c", "java $JAVA_OPTS -jar $(find /leonardo -name 'leonardo*.jar')"]

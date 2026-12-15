FROM debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 iproute2 libsqlite3-0 libgcc-s1 libssl3t64 libstdc++6 ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && install -d -o 10001 -g 10001 -m 0700 /handoff \
 && install -d -o 10001 -g 10001 -m 0755 /opt/fixture \
 && printf '%s\n' 'Dedicated acceptance volume, initializer must run as UID 10001' >/handoff/.fixture-volume \
 && chown 10001:10001 /handoff/.fixture-volume
COPY --chmod=0555 two_node_job_smoke /opt/fixture/two_node_job_smoke
COPY --chmod=0444 split_acceptance.py container_case.py /opt/fixture/
WORKDIR /opt/fixture
USER 10001:10001

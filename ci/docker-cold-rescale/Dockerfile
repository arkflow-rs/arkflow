FROM debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 libsqlite3-0 libgcc-s1 libssl3t64 libstdc++6 ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && install -d -o 10001 -g 10001 -m 0700 /handoff \
 && touch /handoff/.fixture-volume
COPY --chmod=0555 arkflow_server /opt/fixture/arkflow_server
COPY --chmod=0444 fixture.py /opt/fixture/fixture.py
USER 10001:10001
WORKDIR /tmp
ENTRYPOINT ["python3", "-B", "/opt/fixture/fixture.py"]

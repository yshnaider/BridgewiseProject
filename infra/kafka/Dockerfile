# One-shot topic creator. The script is baked in (no bind mount needed).
FROM apache/kafka:4.3.2
COPY create-topics.sh /init/create-topics.sh
ENTRYPOINT ["/bin/bash", "/init/create-topics.sh"]

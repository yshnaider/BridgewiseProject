# One-shot cluster/bucket/index setup. The script is baked in (no bind mount needed).
FROM couchbase:community-7.6.2
COPY init.sh /init/init.sh
ENTRYPOINT ["/bin/bash", "/init/init.sh"]

# Image for the network shaping sidecars (compose profile "shaped"): only tc/ip.
# The script is mounted from ops/netem.sh by compose.
FROM alpine:3.25.0
RUN apk add --no-cache iproute2
ENTRYPOINT ["sh", "/netem.sh"]

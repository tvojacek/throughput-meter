FROM alpine:3.25.0
RUN apk add --no-cache openssl
COPY passwords.sh /passwords.sh
ENTRYPOINT ["sh", "/passwords.sh"]

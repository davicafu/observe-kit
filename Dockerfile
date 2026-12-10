# One image per reference service. `make build` cross-compiles the binaries on
# the host first: compiling inside the Colima VM (2 vCPUs, QEMU) took 30+ min.
FROM alpine:3.22
ARG SERVICE
RUN adduser -D -H app
USER app
COPY bin/${SERVICE} /usr/local/bin/service
ENTRYPOINT ["/usr/local/bin/service"]

# syntax=docker/dockerfile:1
#
# rtlamr2ha development image. ALL development happens inside this container:
# building, testing, linting, running. Nothing is installed on the host.
#
# Build/run it through scripts/dev (works with Docker and rootless Podman).

ARG GO_IMAGE=docker.io/library/golang:1.27-trixie

# ---------------------------------------------------------------------------
# librtlsdr built from source, pinned to the version the old stack ships, so
# USB/tuner behavior matches what users run today. Also provides rtl_tcp,
# rtl_test, rtl_sdr, rtl_eeprom for hardware debugging and IQ captures.
# ---------------------------------------------------------------------------
FROM ${GO_IMAGE} AS rtlsdr
ARG RTL_SDR_VERSION=v2.0.3
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake libusb-1.0-0-dev pkg-config \
    && git clone --depth 1 --branch ${RTL_SDR_VERSION} https://gitea.osmocom.org/sdr/rtl-sdr.git /src/rtl-sdr \
    && cmake -S /src/rtl-sdr -B /src/rtl-sdr/build \
         -DCMAKE_INSTALL_PREFIX=/opt/rtlsdr \
         -DDETACH_KERNEL_DRIVER=ON -DENABLE_ZEROCOPY=ON -DINSTALL_UDEV_RULES=OFF -Wno-dev \
    && cmake --build /src/rtl-sdr/build -j"$(nproc)" \
    && cmake --install /src/rtl-sdr/build

# ---------------------------------------------------------------------------
# Go tools, pinned. rtlamr is installed in two versions:
#   rtlamr          v0.9.7  vendoring base + golden-test reference
#   rtlamr-v0.9.5           what rtlamr2mqtt users run today (parity checks)
# ---------------------------------------------------------------------------
FROM ${GO_IMAGE} AS gotools
ARG GOLANGCI_LINT_VERSION=v2.16.0
ARG GOPLS_VERSION=v0.25.0
ARG DELVE_VERSION=v1.28.0
ARG XTOOLS_VERSION=v0.54.0
ARG GOTESTSUM_VERSION=v1.13.0
ARG GOVULNCHECK_VERSION=v1.11.0
ARG RTLAMR_VERSION=v0.9.7
ARG RTLAMR_LEGACY_VERSION=v0.9.5
ENV GOBIN=/out CGO_ENABLED=0
RUN go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@${GOLANGCI_LINT_VERSION} \
    && go install golang.org/x/tools/gopls@${GOPLS_VERSION} \
    && go install github.com/go-delve/delve/cmd/dlv@${DELVE_VERSION} \
    && go install golang.org/x/tools/cmd/goimports@${XTOOLS_VERSION} \
    && go install gotest.tools/gotestsum@${GOTESTSUM_VERSION} \
    && go install golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION} \
    && go install github.com/bemasher/rtlamr@${RTLAMR_VERSION} \
    && GOBIN=/tmp/legacy go install github.com/bemasher/rtlamr@${RTLAMR_LEGACY_VERSION} \
    && mv /tmp/legacy/rtlamr /out/rtlamr-${RTLAMR_LEGACY_VERSION}

# ---------------------------------------------------------------------------
# Final dev image
# ---------------------------------------------------------------------------
FROM ${GO_IMAGE}

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential pkg-config cmake \
        libusb-1.0-0-dev usbutils \
        mosquitto mosquitto-clients \
        jq less vim-tiny procps netcat-openbsd sudo \
    && rm -rf /var/lib/apt/lists/*

COPY --from=rtlsdr /opt/rtlsdr /usr/local
COPY --from=gotools /out/ /usr/local/bin/
RUN ldconfig

# Writable cache/home for whatever UID the container runs as (the host user's
# UID under Docker, or root-mapped-to-host-user under rootless Podman).
# scripts/dev mounts a named volume here so module/build caches persist.
ENV HOME=/cache/home \
    GOPATH=/cache/go \
    GOCACHE=/cache/go-build \
    GOLANGCI_LINT_CACHE=/cache/golangci-lint \
    GOFLAGS=-buildvcs=false \
    CGO_ENABLED=1 \
    PATH=/cache/go/bin:/usr/local/go/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
RUN mkdir -p /cache/home /cache/go /cache/go-build /cache/golangci-lint \
    && chmod -R 1777 /cache \
    && git config --system --add safe.directory '*'

WORKDIR /workspace
CMD ["bash"]

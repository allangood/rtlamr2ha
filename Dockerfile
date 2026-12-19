# syntax=docker/dockerfile:1
#
# rtlamr2ha release image: one binary that needs only glibc (librtlsdr and
# libusb are linked statically), on Debian slim.
#
# Builds for linux/amd64 and linux/arm64 from any build host by
# cross-compiling in the build stage; the final stage has no RUN, so no CPU
# emulation is needed:
#
#   docker build --platform linux/arm64 --build-arg VERSION=2026.12.19 -t rtlamr2ha .
#
# (This is not the development image: that is .devcontainer/Dockerfile.)

ARG GO_IMAGE=docker.io/library/golang:1.27-trixie
ARG RUNTIME_IMAGE=docker.io/library/debian:trixie-slim

FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
ARG BUILDARCH
ARG TARGETARCH
# Pinned. libusb is built without udev (not available statically, and not
# needed in a container: devices are enumerated through sysfs). The checksum
# was recorded from the official release tarball.
ARG LIBUSB_VERSION=1.0.30
ARG LIBUSB_SHA256=fea36f34f9156400209595e300840767ab1a385ede1dc7ee893015aea9c6dbaf
ARG RTL_SDR_VERSION=v2.0.3

# Toolchain for the target: the native gcc, or a Debian cross compiler.
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) triple=x86_64-linux-gnu ;; \
      arm64) triple=aarch64-linux-gnu ;; \
      *) echo "unsupported TARGETARCH $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    pkgs="cmake pkg-config bzip2 make"; \
    if [ "$TARGETARCH" = "$BUILDARCH" ]; then cc=gcc; \
    else \
      cc="$triple-gcc"; \
      # The cross gcc only recommends the target libc headers: name them.
      pkgs="$pkgs gcc-$(echo "$triple" | tr _ -) libc6-dev-$TARGETARCH-cross"; \
    fi; \
    apt-get update; apt-get install -y --no-install-recommends $pkgs; \
    rm -rf /var/lib/apt/lists/*; \
    printf 'TRIPLE=%s\nCC=%s\n' "$triple" "$cc" > /toolchain.env

# libusb, static, no udev.
RUN set -eu; . /toolchain.env; \
    curl -fsSL -o /tmp/libusb.tar.bz2 \
      "https://github.com/libusb/libusb/releases/download/v${LIBUSB_VERSION}/libusb-${LIBUSB_VERSION}.tar.bz2"; \
    echo "${LIBUSB_SHA256}  /tmp/libusb.tar.bz2" | sha256sum -c -; \
    mkdir /src && tar -xjf /tmp/libusb.tar.bz2 -C /src; \
    cd "/src/libusb-${LIBUSB_VERSION}"; \
    ./configure --host="$TRIPLE" CC="$CC" --prefix=/opt/deps \
      --disable-udev --enable-static --disable-shared; \
    make -j"$(nproc)"; make install

# librtlsdr, static, against that libusb.
ENV PKG_CONFIG_LIBDIR=/opt/deps/lib/pkgconfig PKG_CONFIG_PATH=
RUN set -eu; . /toolchain.env; \
    git clone --depth 1 --branch "${RTL_SDR_VERSION}" https://gitea.osmocom.org/sdr/rtl-sdr.git /src/rtl-sdr; \
    cmake -S /src/rtl-sdr -B /src/rtl-sdr/build \
      -DCMAKE_SYSTEM_NAME=Linux -DCMAKE_C_COMPILER="$CC" \
      -DCMAKE_INSTALL_PREFIX=/opt/deps -DCMAKE_FIND_ROOT_PATH=/opt/deps \
      -DDETACH_KERNEL_DRIVER=ON -DINSTALL_UDEV_RULES=OFF -Wno-dev; \
    cmake --build /src/rtl-sdr/build --target rtlsdr_static -j"$(nproc)"; \
    install -D -m 644 /src/rtl-sdr/build/src/librtlsdr.a /opt/deps/lib/librtlsdr.a; \
    install -D -m 644 /src/rtl-sdr/include/rtl-sdr.h /opt/deps/include/rtl-sdr.h; \
    install -D -m 644 /src/rtl-sdr/include/rtl-sdr_export.h /opt/deps/include/rtl-sdr_export.h; \
    sed -e 's|@prefix@|/opt/deps|; s|@exec_prefix@|${prefix}|; s|@libdir@|${exec_prefix}/lib|; s|@includedir@|${prefix}/include|' \
        -e 's|@RTLSDR_PC_LIBS@||; s|@RTLSDR_PC_CFLAGS@||; s|@VERSION@|'"${RTL_SDR_VERSION#v}"'|' \
        /src/rtl-sdr/librtlsdr.pc.in > /opt/deps/lib/pkgconfig/librtlsdr.pc; \
    printf '#!/bin/sh\nexec pkg-config --static "$@"\n' > /usr/local/bin/pkg-config-static; \
    chmod +x /usr/local/bin/pkg-config-static

WORKDIR /src/rtlamr2ha
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

ARG VERSION=dev
RUN set -eu; . /toolchain.env; \
    CGO_ENABLED=1 GOOS=linux GOARCH="$TARGETARCH" CC="$CC" PKG_CONFIG=pkg-config-static \
      go build -trimpath -buildvcs=false -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/rtlamr2ha ./cmd/rtlamr2ha

# ---------------------------------------------------------------------------
FROM ${RUNTIME_IMAGE}
ARG VERSION=dev
COPY --from=build /out/rtlamr2ha /usr/bin/rtlamr2ha
LABEL org.opencontainers.image.title="rtlamr2ha" \
      org.opencontainers.image.description="RTL-SDR utility meter reader for Home Assistant (MQTT)" \
      org.opencontainers.image.source="https://github.com/allangood/rtlamr2ha" \
      org.opencontainers.image.licenses="AGPL-3.0-only" \
      org.opencontainers.image.version="${VERSION}" \
      io.hass.type="addon" \
      io.hass.version="${VERSION}"
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/bin/rtlamr2ha"]

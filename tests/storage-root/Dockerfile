# Build with verify.sh. Only the five fixture files and embedded readers
# enter the build context. QEMU runs natively with an x86_64 Debian guest.
ARG GUEST=linux/amd64
FROM --platform=$GUEST debian:trixie-slim AS guest
ENV DEBIAN_FRONTEND=noninteractive
RUN set -eu; apt-get -o Acquire::Retries=0 -o Acquire::http::Timeout=40 update --error-on=any; \
    apt-get -o Acquire::Retries=0 -y install --no-install-recommends \
        cpio kmod busybox-static python3 e2fsprogs quota attr xz-utils util-linux coreutils lvm2; \
    cd /tmp; kernel=$(apt-cache depends linux-image-amd64 | awk '/^[ ]*Depends: linux-image-[0-9]/{print $2;exit}'); \
    test -n "$kernel"; apt-get download "$kernel"; dpkg-deb -x ./linux-image-*.deb /; \
    kern=$(basename /lib/modules/*); depmod "$kern"; echo "$kern" > /guest-version; \
    dpkg-query -W e2fsprogs quota lvm2; mkdir /work; chown 65532 /work
WORKDIR /work
COPY --chown=65532:65532 src /src
COPY --chown=65532:65532 lab /lab
COPY --chown=65532:65532 bundle.py /handoff/bundle.py
USER 65532
RUN --network=none python3 /handoff/bundle.py --root-project

FROM debian:13-slim
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get -o Acquire::Retries=0 -o Acquire::http::Timeout=40 update --error-on=any && \
    apt-get -o Acquire::Retries=0 -y install --no-install-recommends qemu-system-x86 util-linux && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
COPY --from=guest /work/root.cpio /fixture/root.cpio
COPY --from=guest /boot/vmlinuz-* /fixture/vmlinuz
COPY --from=guest /lab/run.sh /lab/run.sh
USER 65532
ENTRYPOINT ["/bin/bash", "/lab/run.sh"]

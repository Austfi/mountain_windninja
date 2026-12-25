# Ubuntu 24.04 CLI compiled from firelab/windninja tag 4.0.0 with NINJAFOAM=ON.
FROM ghcr.io/austfi/mountain-windninja@sha256:fe9547cb3783781ac9e88be0829445c4c0f3c4d952533a62ee3b9226d85cb0e4
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
ENV WM_PROJECT_INST_DIR=/opt \
    OMPI_ALLOW_RUN_AS_ROOT=1 \
    OMPI_ALLOW_RUN_AS_ROOT_CONFIRM=1 \
    OMPI_MCA_btl=self,tcp \
    OMPI_MCA_rmaps_base_oversubscribe=1

# SHA-256 published by the OpenFOAM Foundation in the noble amd64 Packages index.
RUN set -e; \
    apt-get -o Acquire::Retries=3 update; \
    apt-get install -y --no-install-recommends curl build-essential git file bison flex; \
    for base in https://dl.openfoam.org/ubuntu \
                https://downloads.sourceforge.net/project/foam/foam/ubuntu \
                https://netix.dl.sourceforge.net/project/foam/foam/ubuntu; do \
      if curl -fsSL --connect-timeout 15 --max-time 130 --retry 2 \
            "$base/dists/noble/main/binary-amd64/openfoam11_20240612_amd64.deb" -o /tmp/openfoam11.deb && \
         echo '79066adb44dbbc97081b3fcd4b613b24f012e5602b94506fa5f1a55ef7aa2d81  /tmp/openfoam11.deb' | sha256sum --check -; then break; fi; \
      rm -f /tmp/openfoam11.deb; \
    done; \
    test -s /tmp/openfoam11.deb; \
    apt-get -o Acquire::Retries=3 install -y --no-install-recommends /tmp/openfoam11.deb; \
    rm -f /tmp/openfoam11.deb; rm -rf /var/lib/apt/lists/*

# Build the WindNinja wall, inlet and initialization code for OpenFOAM 11.
RUN git clone --depth=1 --branch 4.0.0 https://github.com/firelab/windninja.git /tmp/wn && \
    test "$(git -C /tmp/wn rev-parse HEAD)" = f1ec520882ae50a08e5a3b251311aa7314e12443
RUN source /opt/openfoam11/etc/bashrc; set -e; \
    test "$WM_PROJECT_VERSION" = 11; \
    mkdir -p "$FOAM_USER_LIBBIN" "$FOAM_USER_APPBIN"; \
    cd /tmp/wn/src/ninjafoam/11; \
    wmake -j 4 libso; \
    cd utility/applyInit; wmake; \
    install -m 755 "$FOAM_USER_APPBIN/applyInit" "$FOAM_APPBIN/applyInit"; \
    install -m 644 "$FOAM_USER_LIBBIN/libWindNinja.so" "$FOAM_LIBBIN/libWindNinja.so"; \
    cd /data; rm -rf /tmp/wn "$FOAM_USER_LIBBIN/libWindNinja.so" "$FOAM_USER_APPBIN/applyInit"; \
    test -s "$WINDNINJA_DATA/ninjafoam/11/system/controlDict_simpleFoam"; \
    test -s "$WINDNINJA_DATA/tz_world.zip"; \
    for app in applyInit blockMesh decomposePar reconstructPar renumberMesh topoSet refineMesh foamRun foamPostProcess mpiexec; do command -v "$app"; done; \
    ldd "$FOAM_LIBBIN/libWindNinja.so" > /tmp/foam-libs; ldd "$FOAM_APPBIN/applyInit" >> /tmp/foam-libs; \
    if grep 'not found' /tmp/foam-libs; then exit 1; fi; \
    applyInit -help >/dev/null; foamRun -help >/dev/null; foamPostProcess -help >/dev/null; \
    WindNinja_cli --version | grep -F 'WindNinja version: 4.0.0'
RUN printf '%s\n' '#!/bin/bash' 'breck_argv=("$@")' 'set --' 'source /opt/openfoam11/etc/bashrc' \
    'test "$WM_PROJECT_VERSION" = 11 || exit 1' 'exec "${breck_argv[@]}"' >/usr/local/bin/breck-openfoam && chmod 755 /usr/local/bin/breck-openfoam
LABEL org.opencontainers.image.description="WindNinja 4.0.0 and OpenFOAM Foundation 11 for the Breckenridge forecast"
ENTRYPOINT ["/usr/local/bin/breck-openfoam"]
CMD ["WindNinja_cli", "--version"]

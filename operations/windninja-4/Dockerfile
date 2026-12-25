FROM ubuntu:24.04 AS libraries
ENV DEBIAN_FRONTEND=noninteractive TZ=UTC
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates libgdal-dev libnetcdf-dev libshp-dev libhwloc-dev \
      libboost-date-time-dev libboost-program-options-dev libboost-test-dev \
      libgomp1 && rm -rf /var/lib/apt/lists/*

FROM libraries AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
      git cmake pkg-config build-essential ninja-build
RUN git clone --depth=1 --branch 4.0.0 https://github.com/firelab/windninja.git /src && \
    test "$(git -C /src rev-parse HEAD)" = f1ec520882ae50a08e5a3b251311aa7314e12443 && \
    test "$(cat /src/VERSION)" = 4.0.0
RUN cmake -G Ninja -S /src -B /build -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_CXX_FLAGS_RELEASE="-O2 -DNDEBUG" -DSUPRESS_WARNINGS=ON \
      -DNINJA_GUI=OFF -DNINJA_CLI=ON -DNINJAFOAM=ON -DOPENMP_SUPPORT=ON \
      -DBUILD_TESTING=OFF -DDISABLE_THREDDS_UPDATE=ON -DPHONE_HOME_QUERIES=OFF && \
    cmake --build /build --parallel 4 && cmake --install /build

# Upstream CLI with its normal option parser. Only the mass solver is used here.
# OpenFOAM and the previous research image's forecast downloaders are not needed.
FROM libraries
COPY --from=build /usr/local/ /usr/local/
ENV WINDNINJA_DATA=/usr/local/share/windninja
LABEL org.opencontainers.image.version="4.0.0" \
      org.opencontainers.image.source="https://github.com/Austfi/mountain_windninja"
RUN ldconfig && WindNinja_cli --version | tee /tmp/version && \
    grep -F "WindNinja version: 4.0.0" /tmp/version
WORKDIR /data
CMD ["WindNinja_cli", "--version"]

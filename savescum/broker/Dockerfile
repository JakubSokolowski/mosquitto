FROM debian:bookworm-slim AS build

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    ninja-build \
    pkg-config \
    libcjson-dev \
    libssl-dev \
    libsqlite3-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .

RUN cmake -B build -G Ninja \
    -DCMAKE_C_COMPILER=gcc \
    -DCMAKE_CXX_COMPILER=g++ \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DCMAKE_C_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer -O1 -g" \
    -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer -O1 -g" \
    -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined" \
    -DCMAKE_SHARED_LINKER_FLAGS="-fsanitize=address,undefined" \
    -DCMAKE_MODULE_LINKER_FLAGS="-fsanitize=address,undefined" \
    -DWITH_LTO=OFF \
    -DWITH_TESTS=OFF \
    -DWITH_DOCS=OFF \
    -DWITH_LIB_CPP=OFF \
    -DWITH_CLIENTS=OFF \
    -DWITH_CTRL_SHELL=OFF \
    -DWITH_WEBSOCKETS=ON \
    -DWITH_WEBSOCKETS_BUILTIN=ON \
    -DWITH_TLS=ON \
    -DWITH_PLUGIN_DYNAMIC_SECURITY=ON \
    -DWITH_PLUGIN_PERSIST_SQLITE=ON \
    -DWITH_PLUGIN_EXAMPLES=OFF \
    -DWITH_PLUGIN_SPARKPLUG_AWARE=OFF \
    -DINC_MEMTRACK=ON \
    && cmake --build build -j"$(nproc)" \
    && cmake --install build --prefix /out

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    libasan8 \
    libubsan1 \
    llvm \
    libcjson1 \
    libssl3 \
    libsqlite3-0 \
    netcat-openbsd \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf "$(which llvm-symbolizer-14 || which llvm-symbolizer)" /usr/bin/llvm-symbolizer || true

COPY --from=build /out/ /usr/local/
RUN ldconfig && mkdir -p /etc/mosquitto /var/lib/mosquitto

COPY savescum/broker/broker1.conf /etc/mosquitto/broker1.conf
COPY savescum/broker/broker2.conf /etc/mosquitto/broker2.conf
COPY savescum/broker/entrypoint-broker1.sh /usr/local/bin/entrypoint-broker1.sh
COPY savescum/broker/entrypoint-broker2.sh /usr/local/bin/entrypoint-broker2.sh
RUN chmod +x /usr/local/bin/entrypoint-broker1.sh /usr/local/bin/entrypoint-broker2.sh

EXPOSE 1883/tcp 9001/tcp
ENTRYPOINT ["/usr/local/sbin/mosquitto"]

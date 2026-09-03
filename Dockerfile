FROM ubuntu:24.04 AS block-mirror-builder

RUN apt-get update -y \
    && apt-get install -y build-essential \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build/fast_path
COPY fast_path/block_ring_protocol.h fast_path/hl_node_block_mirror.c fast_path/Makefile ./
RUN make libhl_node_block_mirror.so

FROM ubuntu:24.04

ARG USERNAME=hluser
ARG USER_UID=10000
ARG USER_GID=$USER_UID
ARG CHAIN=Mainnet

# Define URLs as environment variables
ARG PUB_KEY_URL=https://raw.githubusercontent.com/hyperliquid-dex/node/refs/heads/main/pub_key.asc
ARG HL_VISOR_URL=https://binaries.hyperliquid.xyz/Mainnet/hl-visor
ARG HL_VISOR_ASC_URL=https://binaries.hyperliquid.xyz/Mainnet/hl-visor.asc

# Create user and install dependencies
RUN groupadd --gid $USER_GID $USERNAME \
    && useradd --uid $USER_UID --gid $USER_GID -m $USERNAME \
    && apt-get update -y && apt-get install -y curl gnupg \
    && apt-get clean && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /home/$USERNAME/hl/data && chown -R $USERNAME:$USERNAME /home/$USERNAME/hl

# Dormant unless LD_PRELOAD is explicitly set. The opt-in compose override
# enables it only for a planned fast-path deployment.
COPY --from=block-mirror-builder \
    /build/fast_path/libhl_node_block_mirror.so \
    /usr/local/lib/libhl_node_block_mirror.so

USER $USERNAME
WORKDIR /home/$USERNAME

# Configure the selected chain.
RUN printf '{"chain":"%s"}\n' "$CHAIN" > /home/$USERNAME/visor.json

# Import GPG public key
RUN curl --fail --location --retry 3 -o /home/$USERNAME/pub_key.asc "$PUB_KEY_URL" \
    && gpg --batch --import /home/$USERNAME/pub_key.asc

# Download and verify hl-visor binary
RUN curl --fail --location --retry 3 -o /home/$USERNAME/hl-visor "$HL_VISOR_URL" \
    && curl --fail --location --retry 3 -o /home/$USERNAME/hl-visor.asc "$HL_VISOR_ASC_URL" \
    && gpg --batch --verify /home/$USERNAME/hl-visor.asc /home/$USERNAME/hl-visor \
    && chmod +x /home/$USERNAME/hl-visor

# Expose gossip and local API ports.
EXPOSE 3001 4000-4010

# Run a non-validating node
ENTRYPOINT ["/home/hluser/hl-visor", "run-non-validator"]

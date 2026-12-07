# syntax=docker/dockerfile:1.11
#
# OSINT Intelligence Core — 十三個服務的 multi-stage build。
#
# 用法（從 repo 根目錄）：
#   docker build -f docker/Dockerfile --target osint-api -t osint-core/osint-api:0.1.0 .
# 十三個 target：osint-api / osint-collector / osint-normalizer /
#              osint-deduplicator / osint-entity-worker / osint-indexer /
#              osint-graph-worker / osint-embedding-worker / osint-stix-worker /
#              osint-discovery-worker / osint-chunk-worker / osint-chunk-embedder /
#              osint-cooccurrence-worker
#
# ---------------------------------------------------------------------------
# 為什麼用 BuildKit cache mount 而不是 cargo-chef
# ---------------------------------------------------------------------------
# cargo-chef 的做法是把相依樹「烘」成一層獨立的 image layer，好處是跨 build
# （甚至跨 CI run，只要有 layer cache）都能重用；代價是多一個 `cargo install
# cargo-chef` 步驟（或多釘一個第三方 base image），而且 recipe.json 對 24 個
# crate 的 path dependency workspace 要多一輪 prepare/cook。
#
# 這裡改用 `--mount=type=cache` 把 `$CARGO_HOME/registry` 與 `target/` 掛成
# BuildKit 快取：不需要任何額外工具、不會在 image 裡留下相依層，本機連續 build
# 的加速效果與 cargo-chef 相當。
#
# **已知取捨（不要誤以為有跨 run 快取）**：cache mount 存在 BuildKit 的 builder
# 快取裡，不是 image layer，所以 GitHub Actions 預設每個 job 都是冷的，CI 上
# 每次都會全量重編。V0.1 的 CI image build 本來就只跑一次，這個代價可以接受；
# 真的要省 CI 時間時應該加 `cache-from/cache-to: type=gha`，而不是換回 cargo-chef。
#
# 因為 target/ 在 cache mount 裡（build 結束就看不到了），binary 必須在**同一個
# RUN 指令內**複製到 /out，之後的 stage 才拿得到。
#
# ---------------------------------------------------------------------------
# Base image 釘選
# ---------------------------------------------------------------------------
# tag + digest 雙重釘選。tag 給人看，digest 才是真正決定拉到什麼的東西
# （tag 會被上游覆寫，digest 不會）。更新方式：
#   curl -s https://hub.docker.com/v2/repositories/library/rust/tags/<tag> | jq -r .digest
#   curl -s "https://hub.docker.com/v2/repositories/library/debian/tags/?name=bookworm-slim" | jq -r '.results[0].digest'
#
# builder 用 `rust:1.100.0-bookworm`（**不是 -slim**）：它以 buildpack-deps 為底，
# 已經帶 gcc/make/zlib1g-dev/git。rdkafka 走 mklove `./configure`（見 Cargo.toml
# 對 rdkafka 的註解，刻意不用 cmake-build），需要的就是這組工具鏈；換成 -slim
# 會在 rdkafka-sys 的 build script 掛掉。
# digest 2026-11-16 由 Docker Hub API 與 `docker buildx imagetools inspect` 兩處核對一致。
ARG RUST_IMAGE=rust:1.100.0-bookworm@sha256:ade39a710ef85f3506cffcfec3e8a24ba090badef1dff2fb798f71d878833fea
ARG RUNTIME_IMAGE=debian:bookworm-slim@sha256:7c7b2c966bc9ee8cedfeef67e0e279108992c77681fa595db4a9d65c06ccc587

# ===========================================================================
# builder
# ===========================================================================
FROM ${RUST_IMAGE} AS builder

WORKDIR /src

# 不在這裡設 RUSTFLAGS="-D warnings"：warning gate 已經由 CI 的 lint job
# （cargo clippy -D warnings）把關。在 image build 裡再設一次，只會讓
# 「容器建不起來」與「程式碼有 warning」兩種完全不同的故障共用同一個錯誤畫面。
#
# rust-toolchain.toml 釘 `channel = "1.100.0"`，與 base image 內建版本相同，rustup 不會另外下載 toolchain。
# 兩者不一致時 build 會在容器裡多下載一份 toolchain——升版要一起改。
ENV CARGO_TERM_COLOR=never \
    CARGO_INCREMENTAL=0

COPY . .

# 一次把十個服務都編出來。--locked 確保用的是 committed 的 Cargo.lock，
# 而不是讓 cargo 在容器裡悄悄解析出另一組版本（那會讓 image 掃出來的相依
# 跟 cargo-deny/cargo-audit 看到的不一致）。
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --locked --release --workspace --bins \
 && mkdir -p /out \
 && for bin in osint-api osint-collector osint-normalizer \
               osint-deduplicator osint-entity-worker osint-indexer \
               osint-graph-worker osint-embedding-worker osint-stix-worker \
               osint-discovery-worker osint-chunk-worker osint-chunk-embedder \
               osint-cooccurrence-worker; do \
        cp "target/release/$bin" "/out/$bin"; \
    done \
 && ls -l /out

# ===========================================================================
# runtime-base：十個服務共用的執行期底座
# ===========================================================================
#
# **為什麼是 debian:bookworm-slim 而不是 distroless**
#
# distroless/cc 的 CVE 面小得多，但它沒有 shell 也沒有 curl，容器就無法自己做
# HEALTHCHECK——而 SPEC §27 的 exit criteria 要求 compose 起來的服務看得到健康
# 狀態。要同時拿到兩者，得在每個 binary 裡加一個 `--health-check` 子指令當探針，
# 那是 V0.1 範圍外的程式改動。
#
# 目前的取捨：bookworm-slim + curl，攻擊面換健康可觀測性。
# **V1.0 要改掉**：加內建健康探針子指令後換 distroless/cc:nonroot。
# 這條記在 docs/operations/OPERATIONS.md。
FROM ${RUNTIME_IMAGE} AS runtime-base

# `perl-base` 要明確升級：它是 Essential 套件，base image 內建、install 不會碰它。
# 2026-10-06 CI 的 trivy CRITICAL gate 擋下 perl-base 5.36.0-7+deb12u3 的
# CVE-2026-13221／CVE-2026-42496／CVE-2026-8376（修補版 deb12u4）。實測當天
# 上游最新的 bookworm-slim digest（上面那個）裡仍是 deb12u3——換 digest 不夠。
# 刻意只升這一個套件而不是 `apt-get upgrade`：變動範圍明確，掃描結果對得上。
# 上游 digest 內建 deb12u4 之後，這行可以拿掉（`--only-upgrade` 對已最新的套件是 no-op）。
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
 && apt-get install -y --no-install-recommends --only-upgrade perl-base \
 && rm -rf /var/lib/apt/lists/*

# non-root（DEVSECOPS 要求）。uid/gid 固定 10001，不靠 useradd 自動配號——
# 掛 volume 時宿主端要對得上，浮動的 uid 會讓權限問題只在某些機器上出現。
# --no-create-home：服務不需要家目錄，也不該有可寫的家目錄。
RUN groupadd --system --gid 10001 osint \
 && useradd --system --uid 10001 --gid 10001 \
        --no-create-home --home-dir /nonexistent \
        --shell /usr/sbin/nologin osint

# AppConfig::load() 從 cwd 往上找 `config/default.toml`（core-config/src/lib.rs
# 的 find_default_config）。WORKDIR 是 /app，所以設定要放 /app/config/。
# 容器內所有覆寫都走 OSINT__* 環境變數，這個檔只提供預設值。
# ⚠️ 目錄要**先自己建**，不能讓 COPY 順手建。
# 實測（2026-09-12）：只寫 `COPY --chmod=444 config/default.toml
# /app/config/default.toml`，BuildKit 會把 `--chmod` 一併套到它自動建出來的
# 父目錄 `/app/config`，結果是 `dr--r--r--`——目錄少了 execute bit，
# uid 10001 根本走不進去。六個容器全部在啟動時死在
# 「工作區根目錄找不到 config/default.toml」，而檔案其實就在那裡。
WORKDIR /app
RUN mkdir -m 0555 -p /app/config
COPY --chown=root:root --chmod=444 config/default.toml /app/config/default.toml

USER 10001:10001

# ===========================================================================
# 十個服務 stage
# ===========================================================================
#
# 每個 stage 只複製自己那一支 binary。HEALTHCHECK 一律打 127.0.0.1——
# 不管 bind 設成 0.0.0.0 還是 127.0.0.1 都通得過。
#
# ⚠️ **compose 必須把 bind 覆寫成 0.0.0.0**。config/default.toml 的預設是
# 127.0.0.1（本機開發刻意不對外），在容器裡那等於「只有容器自己連得到」，
# HEALTHCHECK 會過但別的容器與宿主都連不上。覆寫值見 docker-compose.yml。

FROM runtime-base AS osint-api
COPY --from=builder --chown=root:root --chmod=555 /out/osint-api /usr/local/bin/osint-api
EXPOSE 18080
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18080/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-api"]

FROM runtime-base AS osint-collector
COPY --from=builder --chown=root:root --chmod=555 /out/osint-collector /usr/local/bin/osint-collector
EXPOSE 18081
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18081/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-collector"]

FROM runtime-base AS osint-normalizer
COPY --from=builder --chown=root:root --chmod=555 /out/osint-normalizer /usr/local/bin/osint-normalizer
EXPOSE 18082
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18082/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-normalizer"]

FROM runtime-base AS osint-deduplicator
COPY --from=builder --chown=root:root --chmod=555 /out/osint-deduplicator /usr/local/bin/osint-deduplicator
EXPOSE 18083
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18083/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-deduplicator"]

FROM runtime-base AS osint-entity-worker
COPY --from=builder --chown=root:root --chmod=555 /out/osint-entity-worker /usr/local/bin/osint-entity-worker
EXPOSE 18084
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18084/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-entity-worker"]

FROM runtime-base AS osint-indexer
COPY --from=builder --chown=root:root --chmod=555 /out/osint-indexer /usr/local/bin/osint-indexer
EXPOSE 18085
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18085/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-indexer"]

FROM runtime-base AS osint-graph-worker
COPY --from=builder --chown=root:root --chmod=555 /out/osint-graph-worker /usr/local/bin/osint-graph-worker
EXPOSE 18086
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18086/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-graph-worker"]

FROM runtime-base AS osint-embedding-worker
COPY --from=builder --chown=root:root --chmod=555 /out/osint-embedding-worker /usr/local/bin/osint-embedding-worker
EXPOSE 18087
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18087/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-embedding-worker"]

FROM runtime-base AS osint-stix-worker
COPY --from=builder --chown=root:root --chmod=555 /out/osint-stix-worker /usr/local/bin/osint-stix-worker
EXPOSE 18088
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18088/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-stix-worker"]

# V0.3 Discovery Engine。原本只能 `cargo run`，2026-09-30 補上容器化。
FROM runtime-base AS osint-discovery-worker
COPY --from=builder --chown=root:root --chmod=555 /out/osint-discovery-worker /usr/local/bin/osint-discovery-worker
EXPOSE 18089
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18089/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-discovery-worker"]

# ADR-016 階段 5 M1 段落切分。e5 tokenizer.json（17 MB、上游公開）不進 repo，
# 在這個 stage 下載並以 sha256 驗證；hash 與 scripts/fetch-e5-tokenizer.sh、
# crates/chunker 的 E5_TOKENIZER_SHA256 是同一顆，三處一起改。
# 用獨立 stage 下載（runtime-base 已有 curl），不讓下載失敗污染其他服務的 build。
FROM runtime-base AS e5-tokenizer
USER root
ARG E5_TOKENIZER_URL=https://huggingface.co/intfloat/multilingual-e5-small/resolve/main/tokenizer.json
# gitleaks generic-api-key 會把變數名裡的「TOKENizer」當成 token 關鍵字（同
# scripts/opensearch-ml-setup-e5.sh 的註解）。這是公開檔案的 sha256，不是憑證。
ARG E5_TOKENIZER_SHA256=0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39 # gitleaks:allow
RUN curl -sSL --fail -o /tmp/tokenizer.json "$E5_TOKENIZER_URL" \
 && echo "${E5_TOKENIZER_SHA256}  /tmp/tokenizer.json" | sha256sum -c -

FROM runtime-base AS osint-chunk-worker
COPY --from=builder --chown=root:root --chmod=555 /out/osint-chunk-worker /usr/local/bin/osint-chunk-worker
# 目錄先自己建，理由同上方 /app/config：COPY --chmod=444 會把 444 套到它自動建的
# 父目錄，/opt/e5 變成 dr--r--r--，uid 10001 進不去（2026-11-18 實測：啟動即
# Permission denied、crashloop）。runtime-base 結尾是 USER 10001，建目錄要切回 root。
USER root
RUN mkdir -m 0555 -p /opt/e5
USER 10001:10001
COPY --from=e5-tokenizer --chown=root:root --chmod=444 /tmp/tokenizer.json /opt/e5/tokenizer.json
ENV OSINT__CHUNK_WORKER__TOKENIZER_PATH=/opt/e5/tokenizer.json
EXPOSE 18090
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18090/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-chunk-worker"]

# ADR-016 階段 5 M2：document.chunked → osint-inference → osint-chunks。不帶模型，推論走 HTTP。
FROM runtime-base AS osint-chunk-embedder
COPY --from=builder --chown=root:root --chmod=555 /out/osint-chunk-embedder /usr/local/bin/osint-chunk-embedder
EXPOSE 18092
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18092/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-chunk-embedder"]

# ADR-016 D9 M3：entity.extracted／document.chunked → 段落↔實體對應與共現配對（只讀寫 Postgres）。
FROM runtime-base AS osint-cooccurrence-worker
COPY --from=builder --chown=root:root --chmod=555 /out/osint-cooccurrence-worker /usr/local/bin/osint-cooccurrence-worker
EXPOSE 18093
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=12 \
    CMD curl -fsS http://127.0.0.1:18093/health || exit 1
ENTRYPOINT ["/usr/local/bin/osint-cooccurrence-worker"]

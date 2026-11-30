# JSON-RPC gateway workspace

`scripts/deploy-lan-ecosystem.sh` builds and installs the gateway with its
in-process balancer and two application backend instances from
`/home/dev/TMSBackend` (override with `TMS_BACKEND_ROOT`). It builds
`main-tms-server` with the `tms,map` features; the backend's `.env` supplies
application and database settings, while the service units set per-instance
ports, TLS files and the gateway Control Plane address. The deployment also
enables all supported LAN gateway protocol profiles. It requires reachable
MongoDB/PostgreSQL services, active local Mosquitto/RabbitMQ services, and the
configured TLS certificate and key. The target IP and ports are constants at
the top of the script; the ingress port is `8443`. The standalone
`gateway-demo-backend` remains available for development but is never installed
by the deployment script.

`scripts/deploy-lan-ecosystem.sh` збирає та встановлює gateway із вбудованим
балансувальником і два екземпляри прикладного backend-а з
`/home/dev/TMSBackend` (шлях можна змінити через `TMS_BACKEND_ROOT`). Збірка
`main-tms-server` вмикає функції `tms,map`; `.env` backend-а задає прикладні
налаштування та БД, а systemd units — порти кожного екземпляра, TLS-файли й
адресу Control Plane шлюзу. Також вмикаються всі підтримувані LAN-профілі
протоколів. Потрібні доступні MongoDB/PostgreSQL, активні локальні
Mosquitto/RabbitMQ та налаштовані TLS сертифікат і ключ. IP і порти вузла
задані на початку скрипту; ingress порт — `8443`. Окремий
`gateway-demo-backend` лишається для розробки, але deployment його не збирає й
не встановлює.

This workspace separates ingress/session concerns from backend selection:

- `json-rpc-gateway` is the transport-facing adapter, message bus, configuration loader, and Control Plane.
- `json-rpc-balancer` owns backend endpoint validation, load-balancing strategy, and persistent backend connection pools.
- `gateway-iot` owns IoT server adapters, broker ingress configuration, and server-side broker I/O; `json-rpc-2-iot` retains client transports. `gateway-sessions` is a separately consumable crate for broker session identity, lifecycle metadata, heartbeat/lease policy, and runtime orchestration. Its `SessionRuntime` validates metadata, applies lifecycle transitions, admits RPC work, and owns transport session resources.

Authenticated session push uses the backend-issued TMS `sessionId`: successful
`login`/`resume` calls register that ID against the gateway transport connection.
Internal services send
`{"action":"push_session","session_id":"<sessionId>","payload":"<JSON-RPC message>"}` to
the Control Plane. The gateway routes the payload without inspecting its JSON-RPC
business content and removes the binding when the transport connection closes.
See the TMS backend documentation for the required `GATEWAY_CONTROL_ADDR` setting.

Адресний push за авторизованою TMS-сесією використовує виданий бекендом
`sessionId`: успішний `login`/`resume` реєструє його для транспортного з'єднання
шлюзу. Внутрішні сервіси надсилають команду
`{"action":"push_session","session_id":"<sessionId>","payload":"<JSON-RPC message>"}`
до Control Plane. Шлюз доставляє payload, не аналізуючи бізнес-вміст JSON-RPC,
і видаляє прив'язку після закриття транспортного з'єднання. Потрібне
налаштування `GATEWAY_CONTROL_ADDR` описане в документації TMS backend-а.
- JSON-RPC-2 is fetched directly from the upstream [`start` branch](https://github.com/vsvictor/JSON-RPC-2/tree/start), which provides reusable accepted-I/O, session, push and transport framing APIs. The workspace-owned `gateway-protocol` crate defines the private gateway/backend envelope and backend adapter. `Cargo.lock` pins the resolved commit; no local upstream checkout is required.

For end-to-end build, environment configuration, backend compatibility, and deployment instructions, see the [ecosystem deployment guide](docs/tutorial.md).

Gateway startup retries backend protocol health checks for up to 60 seconds
before opening ingress listeners. Each failed attempt is logged; an unavailable
or incompatible backend still fails startup explicitly. QUIC ingress sends
transport keep-alives every 10 seconds, below its default 30-second idle timeout.

Під час запуску gateway повторює перевірку протоколу бекендів до 60 секунд,
перш ніж відкрити вхідні порти. Невдалі спроби журналюються; недоступний або
несумісний бекенд усе одно завершує запуск явною помилкою. QUIC ingress надсилає
транспортні keep-alive кожні 10 секунд, до стандартного idle timeout 30 секунд.

To adopt new JSON-RPC-2 changes, run `cargo update -p json-rpc-2-runtime -p json-rpc-2-server`, then rebuild and test the workspace. Keep the updated `Cargo.lock` with the project so normal builds use the same library revision.

## Backend contract

Backends are built with `json-rpc-2-server::RpcServer` and `json-rpc-2-runtime::MultiTransportServer` from JSON-RPC-2. Wrap trusted internal backend protocols with `gateway_protocol::GatewayBackendProtocol` before starting them. The workspace-owned binary version-3 envelope (`JRPC-GW\x03`) carries the client connection ID, source transport, and original opaque payload, without Base64. The backend adapter unwraps it and passes the original bytes and `TransportContext` to the RPC handler. Only the backend parses JSON-RPC; the gateway never inspects business payloads or IDs. See [`gateway-protocol`](crates/gateway-protocol/README.md).

Every framed exchange is acknowledged, including notifications, so pooled connections cannot hang waiting for a nonexistent notification response. Ordinary direct JSON-RPC clients continue to work. Backend push must use the Control Plane, never the pooled connection shared by multiple clients. Gateway metadata is not authentication: do not enable this backend mode on untrusted public listeners.

Framing adds a fixed 17-byte header plus request metadata, not 33% payload expansion. Owned ingress dispatch and the message bus retain `Bytes` ownership; the balancer keeps header/payload separate, and response decoding uses a shared slice. TCP/TLS, HTTP/1, QUIC, and HTTP/3 send separate segments without concatenating the payload. WebSocket, datagram, and broker adapters can still copy at contiguous-frame/library boundaries, as can encryption and receive reassembly: this is **not a kernel/network-wide zero-copy guarantee**. The codec accepts up to 16,776,943 payload bytes; transport-specific limits can be smaller and errors are propagated.

Upgrade gateways and internal backends together: the former Base64 `JRPC-GW/2` and legacy TCP/TLS `JRPC-GW/1` profiles are not supported. Startup health checks reject incompatible backends; requests are not replayed through another profile.

Example backend setup:

```rust,no_run
use std::sync::Arc;
use json_rpc_2_runtime::MultiTransportServer;
use json_rpc_2_server::RpcServer;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let rpc = Arc::new(RpcServer::new());
    rpc.register("echo", |params| async move { Ok(params) }).unwrap();
        let protocol = Arc::new(gateway_protocol::GatewayBackendProtocol::new(rpc));
        let running = MultiTransportServer::new(protocol)
        .set_bind(["0.0.0.0".parse().unwrap()])
        .set_tcp_port(8081)
        .start()
        .await?;
    tokio::signal::ctrl_c().await?;
    running.close().await
}
```

## Gateway configuration

Required process environment (a `.env` file is also loaded):

```dotenv
GATEWAY_BIND=0.0.0.0
GATEWAY_PORT=8443
GATEWAY_MAX_CONNECTIONS=65536
CONTROL_PORT=8500
BACKEND_CONFIG_PATH=./backends.json
LOG_LEVEL=info
```

`GATEWAY_DISPATCH_MAX_CONCURRENT` limits active backend forwards (default `256`); `GATEWAY_DISPATCH_QUEUE_CAPACITY` limits queued messages (default `1024`). Both must be positive integers. When the active limit and queue are full, the gateway rejects the new message without forwarding or replaying it; it does not synthesize a JSON-RPC error because business payloads are opaque. The caller receives no response and its transport/client timeout applies. A warning is logged for each admission rejection.

`GATEWAY_MAX_CONNECTIONS` sets the gateway-wide maximum number of concurrent transport sessions (default `4096`) and must be a positive integer. The same value is applied to each transport runtime, while a shared gateway budget enforces the aggregate limit across transports. The gateway reads it from the process environment or the root `.env` file and overrides the upstream `ServerLimits::default()` value.

`GATEWAY_MAX_CONNECTIONS` задає спільний для шлюзу максимум одночасних транспортних сесій (за замовчуванням `4096`); значення має бути додатним цілим числом. Воно застосовується до runtime кожного транспорту, а спільний лічильник шлюзу забезпечує сумарне обмеження між транспортами. Параметр зчитується зі змінних середовища або кореневого файлу `.env` і замінює значення upstream `ServerLimits::default()`.

Prometheus metrics are served at `http://<METRICS_BIND>:<METRICS_PORT>/metrics` on a separate listener. Defaults are `METRICS_BIND=127.0.0.1` and `METRICS_PORT=9090`; the port must be nonzero. The exporter includes `gateway_backend_circuit_open` (0/1 per backend and transport), `gateway_backend_requests_rejected_total`, `gateway_dispatch_requests_rejected_total`, and `gateway_backend_circuit_probe_total` (success, failure, or cancellation). Metric labels are limited to configured backend IDs, transport names, and fixed outcome/reason values; connection IDs and request IDs are never labels.

The `json-rpc-gateway` library exposes `inbound_traffic_bytes()` and `outbound_traffic_bytes()` to read cumulative JSON-RPC payload bytes since process start. These count message payloads (including successfully queued pushes), not transport framing, encryption, or network headers. Бібліотека `json-rpc-gateway` надає функції `inbound_traffic_bytes()` та `outbound_traffic_bytes()` для зчитування накопичених байтів JSON-RPC від моменту запуску процесу. Вони рахують корисне навантаження повідомлень (включно з успішно поставленими в чергу push-повідомленнями), але не враховують обрамлення транспорту, шифрування чи мережеві заголовки.

Control Plane `list_components` includes these counters as `gateway.inbound_traffic_bytes` and `gateway.outbound_traffic_bytes`. They are sampled independently and are not an atomic snapshot. Control Plane `list_components` повертає ці лічильники в полях `gateway.inbound_traffic_bytes` і `gateway.outbound_traffic_bytes`. Значення зчитуються незалежно й не утворюють атомарний знімок.

Logging policy: `ERROR` is for gateway-internal or startup failures, `WARN` for rejected requests, failed operations and recoverable backend/transport errors, `INFO` for listener/session lifecycle and circuit state transitions, `DEBUG` for complete inbound/outbound JSON-RPC, backend, push and Control Plane payloads with peer/endpoint and direction, and `TRACE` for high-frequency implementation details. DEBUG payloads are intentionally complete and can include credentials, tokens, personal data, or other secrets; enable DEBUG only with appropriate access controls, retention, and redaction at the log collection boundary. Payloads are not emitted at INFO or higher.

Gateway tracing output (including balancer/library events) is written to stdout by a dedicated worker thread through a bounded 1024-record queue. Slow stdout/journald does not block RPC tasks on output I/O; formatting still happens on the emitting thread. When the queue fills, new records at any level are dropped rather than blocking. `gateway_log_records_dropped_total` reports queue losses once per second; it does not measure downstream stdout/journald delivery failures. On graceful shutdown (Ctrl+C or Unix SIGTERM, including systemd stop) the worker guard attempts a bounded drain; abrupt process termination can lose queued logs.

`GATEWAY_PORT` is the fallback for TCP and UDP. Other enabled transports are selected with `GATEWAY_<TRANSPORT>_PORT` (hyphens become underscores); set these to the same value to share ingress. For WebSocket over TLS, use `GATEWAY_WS_TLS_PORT` (WSS endpoint `/ws`). Gateway-owned `GatewayIngress` groups listeners by IP-protocol/port: one physical listener owns each group, while transport contexts retain their original identifiers. Classification, ALPN policy, association selection, and the SRT relay live in `crates/json-rpc-gateway/src/ingress`, not in JSON-RPC-2. The library supplies reusable accepted-stream, accepted-connection, HTTP-router and datagram-lane APIs; standalone adapters and broker consumers reuse its ordinary runtime. MQTT and AMQP remain external broker consumers, requiring `MQTT_BROKER_URL` and `AMQP_BROKER_URL`; TLS/WSS/QUIC/HTTP3 require `TLS_CERT_PATH` and `TLS_KEY_PATH`. Unconfigured optional transports are not implicitly enabled.

TCP/TLS/HTTP/WS are dispatched directly after bounded prefix detection and, where needed, TLS termination. Ordinary UDP profiles share one reader and bounded owned-packet lanes; QUIC retains ECN, destination-IP and segmentation metadata, with reserved-prefix server connection IDs for short-header dispatch. Shared QUIC disables fixed-bit greasing negotiation to keep long headers distinguishable from RTP/SRT. HTTP/3 and WS-HTTP3 share an endpoint and dispatch POST versus extended CONNECT. SCTP, DCCP and UDP-Lite have independent IP protocol namespaces and can use the same numeric port; raw and WS variants share their native listener. Classification reserves technical HTTP method prefixes, the `WSU2` application envelope and QUIC CID prefix; no business JSON is parsed.

Native SRT is the explicit exception to direct shared I/O: a bounded per-peer internal UDP relay forwards unchanged encrypted libsrt packets to one private loopback listener. This adds socket hops/copies and is not zero-copy. Stream IDs distinguish raw SRT from WS-SRT. A peer's UDP endpoint is dedicated to SRT once admitted, until relay expiry/close; native listener logs see its loopback relay address. Shared listeners drain and release their physical sockets once, not once per alias.

The gateway admits new SRT peers only from structural native induction handshakes, not a shared control bit or arbitrary data. Each peer has one loopback socket/task and a 64-packet queue, bounded by `TransportRuntime` connection limits. Full queues return/log `WouldBlock`; native transport retransmission is not application replay. Mappings expire after 30 seconds without traffic in either direction; native keepalives retain live sessions, while failed handshakes can occupy a slot until expiry. SRT endpoint migration is unsupported. `external_peer` provides diagnostic lookup while a mapping exists; it does not alter backend metadata. Shutdown keeps forwarding while native sessions drain, then cancels the public reader and relay and joins tasks within the close timeout.

Shared-port regression tests belong to the gateway: `cargo test -p json-rpc-gateway ingress::` checks wire-profile dispatch, opaque bytes, lifecycle and socket release. Enable `srt` to include encrypted raw/WS-SRT and relay bounds/expiry tests; run the ignored `shared_port_kernel` test on a kernel with SCTP and UDP-Lite support.

```json
{
  "backends": [
    {
      "id": "backend-1",
      "host": "127.0.0.1",
      "ports": { "tcp": 8081, "http1": 8082, "ws-tcp": 8083 },
      "pool_size": 4
    }
  ]
}
```

The balancer first selects a backend using round robin, then prefers its port matching the ingress transport. If unavailable, it uses TCP, or otherwise the lexicographically first configured transport. Each configured port has `pool_size` persistent connections and an independent circuit breaker. All connections are opened and checked before ingress listeners start; unavailable backends cause startup to fail explicitly. Existing connections are checked periodically; failed or timed-out connections are discarded, and repeated maintenance health-check failures also open the endpoint circuit and pause further maintenance reconnect attempts until recovery is probed. After five consecutive request-time transport or health-check failures, the endpoint circuit opens for 10 seconds by default. Normal round-robin requests skip open endpoints and try the next configured backend without replaying a request; if every endpoint is open, the call fails immediately. Once the cooldown expires, one request at a time may become the half-open probe: the gateway health-checks that endpoint and then forwards that request. The circuit closes only when the exchange succeeds; failure reopens it for another cooldown. QUIC-affinity requests stay pinned and fail rather than moving to another backend. Requests that may have executed are never replayed.

QUIC and WS-QUIC choose a backend once per logical ingress session using round robin. That affinity is keyed by the session UUID, never the peer IP or port, so path migration does not change the backend. Closing the session releases the affinity entry; a failed exchange is not retried on another backend. Other ingress transports retain per-message round robin.

Backend connectors cover all 30 transport identifiers, including `ws-tls`; SRT requires the `srt` feature, and kernel transports require platform support. Local backend-forwarding tests exercise the carriers available in this environment, including encrypted SRT/WS-SRT. Real MQTT/AMQP broker integration tests require isolated brokers configured with `MQTT_BROKER_URL` and `AMQP_BROKER_URL`; they were not run in this environment. The corresponding broker, UDP-Lite, and SCTP compatibility tests check arbitrary binary bytes, metadata, and notification acknowledgements when their prerequisites are available.

SCTP uses one-to-one associations and reassembles partial deliveries until `MSG_EOR`; the upstream regression covers record isolation and EOF. DCCP and WS-DCCP cannot be exercised on this kernel (`Socket type not supported`). These two identifiers remain unverified; registry coverage alone does not imply runtime support. Upstream runtime matrices explicitly exclude unavailable DCCP carriers, without suppressing other socket errors; `JSON_RPC_REQUIRE_DCCP=1` makes their absence a failure on DCCP-capable CI hosts. Production startup still fails if any explicitly requested transport is unavailable.

Optional compatibility tests are ignored by default and fail explicitly if their prerequisites are absent. Run `cargo test -p json-rpc-balancer broker_backends -- --ignored` with `MQTT_BROKER_URL` and `AMQP_BROKER_URL` pointing to isolated test brokers. Run the `udplite_backends`, `sctp_backends`, or `dccp_backends` test selectors with `-- --ignored` on a suitable kernel. The `sctp_backends` selector includes WS-SCTP. Keep broker tests isolated from production services.

Optional per-backend `options` configure `operation_timeout_ms` and `health_check_interval_ms` (both default to 30000, must be positive), plus `circuit_breaker_failure_threshold` (default `5`) and `circuit_breaker_reset_timeout_ms` (default `10000`; all circuit breaker values must be positive). Only transport and health-check failures count toward opening the breaker; JSON-RPC business errors returned by a reachable backend do not. Broker sessions accept `broker_heartbeat_interval_ms` (default 10000) and `broker_session_lease_ms` (default 45000, must exceed the heartbeat). Secure TLS/WS-TLS/QUIC/HTTP3 backends require `tls_ca_path`; `tls_server_name` defaults to `host`, with certificate verification enabled. WS-TLS connects to the resolved backend address while verifying this server name in its WSS URL. SRT backends require `srt_passphrase_env`, naming an environment variable containing the passphrase. Brokers accept `mqtt_url_env` / `amqp_url_env` for URL environment variables and independent `mqtt_request_topic`, `ws_mqtt_request_topic`, `amqp_request_queue`, and `ws_amqp_request_queue` routing overrides. Broker URLs and passphrases should not be stored in committed config files.

Check and test the gateway with `cargo check -p json-rpc-gateway` and `cargo test -p json-rpc-gateway -p json-rpc-balancer`. Persistent session context and push are wired for TCP/TLS, SCTP, encrypted SRT, QUIC, MQTT/AMQP and their connection-oriented WS adapters, including WS-HTTP1, WS-TLS and WS-HTTP3. Raw QUIC push uses separate server-initiated unidirectional streams; SRT uses a distinct push frame and brokers use per-client push routes. Stateless HTTP/datagram requests register only for the request lifetime and have no push queue; Control Plane push is rejected with `PushNotSupportedForTransport`. DCCP has a stable non-push session. Closing a session also removes its client/group registrations; concurrent registration and disconnect cannot leave stale entries.

QUIC acceptance tests rebind the client endpoint from `127.0.0.1` to `127.0.0.2`, verify that the same session continues on the same one of two backends, and exercise unicast, multicast and broadcast through an actual TCP Control Plane connection. HTTP acceptance tests verify rejection during an active request and cleanup after its response.

Broker clients have independent push routes, explicit Close and configurable heartbeats/leases. Defaults are 10-second heartbeats and a 45-second lease; under normal broker progress, an abandoned idle session expires after 45..55 seconds. An admitted request may retain its session while in flight. Broker/network operation delays can extend these bounds. Gateway ingress uses `GATEWAY_BROKER_HEARTBEAT_INTERVAL_MS` and `GATEWAY_BROKER_SESSION_LEASE_MS`; broker backend pool entries use the corresponding `broker_heartbeat_interval_ms` and `broker_session_lease_ms` options. An ordinary MQTT/AMQP consumer cannot immediately observe another client's socket loss. Lifecycle controls remain live under saturated dispatch; the bounded dispatcher rejects excess application requests without replay, and their callers time out rather than receiving synthetic business responses. Push is not a durable mailbox.

### Building with SRT

To build with SRT without installing a system `libsrt`, use `scripts/build-with-srt.sh check -p json-rpc-gateway --features srt` (or replace `check` with `build`/`test`). The script fetches the official [`Haivision/srt`](https://github.com/Haivision/srt) source and builds the pinned `v1.5.7` commit with CMake and OpenSSL encryption. It also supplies the C++ runtime and OpenSSL linker flags required by the static library, without forcing unrelated transitive dependencies such as zstd to be linked statically. A C/C++ compiler, CMake, OpenSSL development files, pkg-config, and libclang (required by the Rust bindings generator) must be available. To update SRT, change `srt_tag` and `srt_commit` together in `scripts/build-with-srt.sh`; the immutable commit pin keeps builds reproducible.

For SRT releases, run the wrapper rather than setting `PKG_CONFIG_PATH` manually: a missing library can make the Rust bindings silently build a vendored library without encryption, preventing gateway startup. The wrapper clears vendored-build overrides, selects static SRT linking only, and checks `SRTO_PBKEYLEN` and `SRTO_PASSPHRASE` before running Cargo.

Для SRT-релізів запускайте цей скрипт, а не задавайте `PKG_CONFIG_PATH` вручну: за відсутності бібліотеки Rust bindings можуть непомітно зібрати vendored-бібліотеку без шифрування, що блокує запуск gateway. Скрипт прибирає перевизначення vendored-збірки, обирає статичне компонування лише для SRT та перевіряє `SRTO_PBKEYLEN` і `SRTO_PASSPHRASE` перед запуском Cargo.

For SRT/WS-SRT ingress, enable the `srt` feature, configure the listener port and set `GATEWAY_SRT_PASSPHRASE` to a shared secret of 10..79 bytes. Startup validates it before opening listeners. This is independent of per-backend `srt_passphrase_env` settings.

Linux/Android UDP-Lite ingress accepts `GATEWAY_UDPLITE_SEND_CHECKSUM_COVERAGE` and `GATEWAY_UDPLITE_RECV_CHECKSUM_COVERAGE` in bytes (default `8`). Coverage `0` protects the entire packet; partial coverage must be at least `8`. Invalid values fail startup.

## Architecture and current upstream boundary

### Component inventory (Control Plane)

Send `{"action":"list_components"}` followed by `\n` to `CONTROL_PORT`.
The response is a single JSON line with `success: true` and `components`:
`gateway` (package version, PID, uptime in seconds, actual transport listeners,
Control Plane and metrics addresses), `balancer` (package version,
`execution: "in_process"`, backend count), and `backends` (configured IDs,
hosts and transport snapshots).

Each transport snapshot contains `transport`, `port`, `pool_size`,
`connected_idle_slots`, `empty_idle_slots`, `busy_slots`, and `circuit`.
Circuit states are `closed` with `consecutive_failures`, `open` with
`retry_after_ms`, or `half_open` with `probe_in_flight`. A busy slot is locked
by an exchange or maintenance; its connection is not inspected. Counts are
a local non-atomic snapshot, not a live health probe: a configured endpoint,
cached connection, or closed circuit does not prove a remote process is running.
Remote PID/version/uptime and secrets are not exposed. No business payload is
parsed, no network health check is triggered, and no pool slot is awaited.
Control Plane remains trusted-network-only and has no authentication.

### Client connections / Клієнтські з'єднання

Send `{"action":"list_connections","limit":100}` followed by `\n` to
`CONTROL_PORT`. Each entry has a gateway-local `id`, the physical carrier
(`tcp`, `quic`, `sctp`, `dccp` or `srt`) and the peer socket address. TCP includes
TLS, HTTP/1.1 and WebSocket upgrades; QUIC includes HTTP/3. QUIC addresses are read from the
live connection and can change after migration. Datagram requests, outbound
broker/backend/database connections and the Control Plane itself are excluded.
Use `next_after_id` as `after_id` in the next request while it is present.
The limit is 1–100, default 100. Pages are live, not a single atomic snapshot:
connections can open or close between requests.

SRT records the external client address, not the gateway's internal relay
address. `complete` indicates transport coverage, not snapshot consistency or
completion of pagination. The Control Plane is unauthenticated and must only
be accessible from a trusted network.

Надішліть `{"action":"list_connections","limit":100}` і `\n` на
`CONTROL_PORT`. Кожен запис містить локальний `id` шлюзу, фізичний транспорт
(`tcp`, `quic`, `sctp`, `dccp` або `srt`) та адресу клієнта. TCP включає TLS, HTTP/1.1 і оновлення
до WebSocket; QUIC включає HTTP/3. Адреса QUIC зчитується з активного
з'єднання і може змінитися після міграції. Datagram-запити, вихідні з'єднання
до брокерів, backend і баз даних та сам Control Plane не включаються.
Поки присутнє `next_after_id`, передавайте його як `after_id` у наступному
запиті. Ліміт — 1–100, типовий — 100. Сторінки не є єдиним атомарним
знімком: з'єднання можуть відкриватися і закриватися між запитами.

Для SRT записується зовнішня адреса клієнта, а не адреса внутрішнього relay.
`complete` означає покриття транспортів, а не атомарність знімка чи завершення
пагінації. Control Plane не має автентифікації та має бути доступним лише у
довіреній мережі.

The workspace uses an Adapter (`GatewayProtocol`), an asynchronous Message Bus (`IncomingEnvelope`), a Strategy (`LoadBalancingStrategy`, default `RoundRobin`), a Pool (`BackendPool`), and a Registry (`SessionRegistry`).

The merged upstream extensions in `start` provide `TransportContext`, session lifecycle callbacks, context-aware JSON-RPC handlers, and transport-specific push channels, plus binary backend metadata, notification acknowledgements, owned ingress dispatch, and segmented outbound messages. Sessionless/request-only carriers intentionally reject unsolicited push. Universal zero-copy across carrier libraries/kernel boundaries is not claimed; DCCP runtime verification still requires a kernel with DCCP support.

Shared-port ingress is implemented for configured local carriers, including the agreed native-SRT relay. The `WSU2` profile now handles Text/Binary plus Close/Ping/Pong independently of carrier liveness; control Ping is answered with a matching Pong without invoking the RPC handler, and Close triggers session cleanup. Full acceptance of every transport is still not claimed: live MQTT/AMQP broker integration was unavailable here, and DCCP/WS-DCCP require a supporting kernel. Broker disconnect detection remains lease-based because ordinary MQTT/AMQP consumers cannot immediately observe another client's socket loss.

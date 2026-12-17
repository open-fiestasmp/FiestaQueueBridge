# Fiesta Queue Bridge

Fiesta Queue Bridge connects Oracle and Luna Velocity proxies to one shared
AJQueue line. It contains a small Python coordinator and a Velocity plugin that
registers a custom AJQueue holder.

The coordinator uses SQLite on the host and accepts signed requests on a
loopback HTTP listener. A remote edge should reach it through a restricted SSH
forward. Keep the listener private; do not open its port to the internet.

## What it does

- Keeps one FIFO across the configured proxy edges.
- Rejects the same account UUID arriving through two edges.
- Lets only the global queue head claim a connection to the main server.
- Holds or denies admissions when an expected edge stops reporting healthy.
- Delays a queue-to-game handoff only when it happens within the configured
  three-second login grace; players who have already waited are sent normally.
- Runs coordinator admission claims off AJQueue's callback thread so a slow
  coordinator does not pause its waiting-room updates.
- Writes queue arrivals and departures in order on a background worker, so
  slow coordinator responses do not block proxy callbacks.
- Suppresses repeat handoffs for ten seconds while a transfer settles, then
  allows AJQueue to retry if the player remains queued.
- Stores queue-only PvP events separately from the main server's player data.
- Keeps queue worlds and their inventories on the queue backend.
- Shows live game, waiting-queue, and priority-queue counts in the server-list
  hover sample; queue counts show as unavailable while the shared snapshot is
  unhealthy, and player names are not exposed there.

The queue fails closed if the coordinator or an expected edge is unavailable.
The coordinator is a single point of service; it does not replicate its
database or promote another host automatically. A proxy restart removes that
edge's queued sessions, so those players must reconnect.

Use a separate SSH connection for the remote coordinator when gameplay also
uses SSH forwarding. See [the tunnel setup](docs/deployment.md#remote-edge-tunnel).

## Handoff protocol

After a successful coordinator claim, the queue holder switches the player's
backend with Velocity's `connect(server)` API. It does not send Minecraft's
Transfer packet, so this queue handoff does not require Velocity's
`accepts-transfers` option. A `multiplayer.disconnect.transfers_disabled`
disconnect points to an incoming transfer rejected by the receiving proxy; do
not enable incoming transfers just to repair this local queue path. Any future
cross-proxy transfer flow must preserve admission checks at its destination.

## Project files

- `coordinator.py`: authenticated HTTP service backed by SQLite.
- `src/main/java`: Velocity and AJQueue adapter.
- `src/test/java`: Java client smoke test.
- `test_coordinator.py`: coordinator behavior tests.
- `integration_smoke.py`: Java client against a temporary coordinator, including
  delayed and unavailable coordinator responses.
- `global-queue.properties.example`: per-edge config template.
- `deploy/fiesta-global-queue.service`: systemd template for the coordinator.

Third-party API JARs are not included. Do not commit live properties, HMAC key
files, databases, or player data.

## Build and test

Install a JDK and Python 3. Set `VELOCITY_API` and `AJQUEUE_API` to paths for
the API JARs used by your proxy and AJQueue installation. Keep those files
outside the repository.

```sh
mkdir -p build/classes build/test-classes
javac -proc:none -encoding UTF-8 \
  -cp "$VELOCITY_API:$AJQUEUE_API" \
  -d build/classes $(find src/main/java -type f -name '*.java' | sort)
javac -proc:none -encoding UTF-8 \
  -cp "build/classes:$VELOCITY_API:$AJQUEUE_API" \
  -d build/test-classes $(find src/test/java -type f -name '*.java' | sort)
cp velocity-plugin.json build/classes/
jar --create --file build/FiestaGlobalQueue.jar -C build/classes .
python3 -m unittest -v test_coordinator.py
VELOCITY_API="$VELOCITY_API" AJQUEUE_API="$AJQUEUE_API" python3 integration_smoke.py
```

The integration smoke test uses those environment variables for its classpath.

For a loopback-only capacity and reconnect test, install Node.js dependencies
and point the test at the built plugin JAR.

```sh
npm ci --prefix tests/capacity
export QUEUE_PLUGIN_JAR="$PWD/build/FiestaGlobalQueue.jar"
python3 tests/capacity/check.py
FIESTA_TEST_DELAY_MS=250 python3 tests/capacity/check.py --readmission
```

The readmission test reconnects the same test account three times while the
mock game alternates between full and available. The delay simulates a slow
coordinator. Both tests start disposable loopback services and clean them up
on exit. The test uses the `minecraft-protocol` package in `tests/capacity`.
Keep the API JARs out of Git unless their owners permit redistribution.

For a distant backend, run the same test with a delayed status response and
health reports. The guard test verifies that missing or unhealthy telemetry
retains AJQueue's slower admission interval on an occupied backend. An empty
backend can admit its first player without a player-carried health report.

```sh
FIESTA_TEST_PING_DELAY_MS=450 FIESTA_TEST_REPORT_HEALTH=1 \
  python3 tests/capacity/check.py --readmission
FIESTA_TEST_PING_DELAY_MS=450 \
  python3 tests/capacity/check.py --readmission --shared-health
FIESTA_TEST_PING_DELAY_MS=450 FIESTA_TEST_REPORT_HEALTH=1 \
  FIESTA_TEST_HEALTH_TPS=17 FIESTA_TEST_HEALTH_MSPT=75 \
  python3 tests/capacity/check.py --health-guard
```

## Setup

See [docs/deployment.md](docs/deployment.md) for the coordinator service, key
files, SSH forward, proxy properties, and rollout checks. See
[docs/design.md](docs/design.md) for queue ordering, leases, and failure cases.

## License

MIT. Velocity and AJQueue remain separate projects with their own licenses.

## Capacity regression test

The loopback test starts Velocity, AJQueue, the shared coordinator and two
mock Minecraft backends. A protocol client enters the waiting backend, moves
to the game when a slot opens, then repeats the handoff. The test checks the
client receives a position packet from each backend. The mock advertises a
backend maximum of 20 and the test configures a limit of six. It does not
connect to a live server.

Build the plugin as described above, then run

```sh
npm ci --prefix tests/capacity --ignore-scripts --no-audit --no-fund
VELOCITY_API="$VELOCITY_API" AJQUEUE_API="$AJQUEUE_API" \
  QUEUE_PLUGIN_JAR=build/FiestaGlobalQueue.jar python3 tests/capacity/check.py
```

The test requires Java, Node.js, npm and Python 3.10 or newer. It downloads
Minecraft protocol test dependencies through npm. API JARs remain local.

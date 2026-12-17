#!/usr/bin/env python3
"""Exercise real Velocity and AJQueue against disposable loopback backends."""
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import zipfile

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent


def required_jar(name, fallback=None):
    value = os.environ.get(name, fallback)
    if not value or not Path(value).is_file():
        raise SystemExit(f"Set {name} to the corresponding local JAR")
    return Path(value).resolve()


def replace_setting(text, key, value):
    pattern = rf"(?m)^{re.escape(key)}:[^\n]*(?:\n[ \t]+-[^\n]*)*"
    text, count = re.subn(pattern, lambda _: f"{key}: {value}", text)
    if count != 1:
        raise ValueError(f"Expected one {key} in AJQueue's default config")
    return text


def wait_for(path, pattern, processes, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"Test process exited with {process.returncode}")
        if path.exists() and pattern in path.read_text(errors="replace"):
            return
        time.sleep(0.2)
    raise RuntimeError(f"Timed out waiting for {pattern} in {path.name}")


def main():
    velocity = required_jar("VELOCITY_API")
    ajqueue = required_jar("AJQUEUE_API")
    plugin = required_jar("QUEUE_PLUGIN_JAR", ROOT / "build/FiestaGlobalQueue.jar")
    with tempfile.TemporaryDirectory(prefix="fiesta-queue-capacity-") as tmp:
        root = Path(tmp)
        proxy = root / "proxy"
        (proxy / "plugins/ajqueue").mkdir(parents=True)
        (proxy / "plugins/fiesta-global-queue").mkdir()
        (proxy / "plugins/bStats").mkdir()
        (proxy / "plugins/bStats/config.txt").write_text("enabled: false\n")
        sockets = []
        try:
            for _ in range(4):
                sock = socket.socket()
                sock.bind(("127.0.0.1", 0))
                sockets.append(sock)
            proxy_port, game_port, queue_port, coordinator_port = [s.getsockname()[1] for s in sockets]
        finally:
            for sock in sockets:
                sock.close()
        config = {"queue": queue_port, "fiesta": game_port, "backendMax": 20,
                  "count": str(root / "count"), "returnToQueue": str(root / "return-to-queue")}
        (root / "config.json").write_text(json.dumps(config))
        (root / "count").write_text("6")
        with zipfile.ZipFile(velocity) as jar:
            settings = jar.read("default-velocity.toml").decode()
        settings = settings.replace('bind = "0.0.0.0:25565"', f'bind = "127.0.0.1:{proxy_port}"')
        settings = settings.replace("online-mode = true", "online-mode = false")
        settings = settings.replace("force-key-authentication = true", "force-key-authentication = false")
        settings = settings.replace('player-info-forwarding-mode = "NONE"', 'player-info-forwarding-mode = "none"')
        settings = settings.replace("login-ratelimit = 3000", "login-ratelimit = 0")
        settings = re.sub(r"(?ms)^\[servers\].*?(?=^\[forced-hosts\])",
                          f'[servers]\nfiesta = "127.0.0.1:{game_port}"\nqueue = "127.0.0.1:{queue_port}"\ntry = ["queue", "fiesta"]\n\n', settings)
        settings = re.sub(r"(?ms)^\[forced-hosts\].*?(?=^\[advanced\])", "[forced-hosts]\n\n", settings)
        if f'127.0.0.1:{proxy_port}' not in settings:
            raise ValueError("Could not set isolated Velocity bind address")
        (proxy / "velocity.toml").write_text(settings)
        (proxy / "velocity.jar").symlink_to(velocity)
        (proxy / "plugins/ajQueue.jar").symlink_to(ajqueue)
        (proxy / "plugins/fiesta-global-queue.jar").symlink_to(plugin)
        with zipfile.ZipFile(ajqueue) as jar:
            settings = jar.read("config.yml").decode()
            updater = jar.read("updater-config.yml")
        for key, value in {
            "queue-servers": "['queue:fiesta']",
            "manual-max-players": "['fiesta:6']",
            "server-groups": "[]",
            "balancer-types": "[]",
            "queue-holder": "fiesta-global",
            "wait-to-load-servers": "true",
            "wait-to-load-servers-delay": "8000",
            "enable-updater": "false",
        }.items():
            settings = replace_setting(settings, key, value)
        (proxy / "plugins/ajqueue/config.yml").write_text(settings)
        (proxy / "plugins/ajqueue/updater-config.yml").write_bytes(updater)
        key = secrets.token_hex(32)
        keys = root / "keys"
        keys.mkdir(mode=0o700)
        key_file = keys / "oracle.key"
        key_file.write_text(key)
        key_file.chmod(0o600)
        properties = proxy / "plugins/fiesta-global-queue/global-queue.properties"
        properties.write_text(f"nodeId=oracle\ncoordinatorUrl=http://127.0.0.1:{coordinator_port}/v1/queue\n"
                              f"hmacKeyHex={key}\nrequestTimeoutMillis=2000\npollIntervalMillis=500\ntransferDelayMillis=1000\n")
        properties.chmod(0o600)
        env = os.environ | {
            "FIESTA_GQ_PORT": str(coordinator_port), "FIESTA_GQ_DB": str(root / "queue.db"),
            "FIESTA_GQ_KEYS_DIR": str(keys), "FIESTA_GQ_NODES": "oracle",
            "FIESTA_GQ_EVENT_NODES": "", "FIESTA_GQ_STATS_EXPORT": "", "PYTHONDONTWRITEBYTECODE": "1",
        }
        processes = []
        logs = []

        def start(name, args, cwd=None):
            log = (root / f"{name}.log").open("w")
            logs.append(log)
            process = subprocess.Popen(args, cwd=cwd, env=env, stdin=subprocess.PIPE,
                                       stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            processes.append(process)

        try:
            start("coordinator", [sys.executable, str(ROOT / "coordinator.py")])
            wait_for(root / "coordinator.log", "listening", processes, 10)
            start("mock", ["node", str(HERE / "mock.js"), str(root / "config.json")])
            wait_for(root / "mock.log", "MOCK_READY fiesta", processes, 15)
            start("proxy", ["java", "-Xms128M", "-Xmx384M", "-XX:ActiveProcessorCount=2",
                            "-jar", "velocity.jar"], proxy)
            wait_for(root / "proxy.log", "Done (", processes, 45)
            wait_for(root / "proxy.log", "Activated the shared holder", processes, 20)
            start("client", ["node", str(HERE / "client.js"), str(proxy_port)])
            wait_for(root / "mock.log", "BACKEND_JOIN queue", processes, 20)
            wait_for(root / "client.log", "CLIENT_QUEUE", processes, 20)
            time.sleep(5)
            if "CLIENT_GAME" in (root / "client.log").read_text():
                raise AssertionError("Player was transferred while the backend had six players")
            (root / "count").write_text("5")
            wait_for(root / "client.log", "CLIENT_GAME 1", processes, 25)
            (root / "count").write_text("6")
            (root / "return-to-queue").touch()
            wait_for(root / "client.log", "CLIENT_QUEUE 2", processes, 20)
            time.sleep(5)
            if "CLIENT_GAME 2" in (root / "client.log").read_text():
                raise AssertionError("Returning player was transferred while the backend had six players")
            (root / "count").write_text("5")
            wait_for(root / "client.log", "CLIENT_GAME 2", processes, 25)
            print("PASS: client entered the game twice, waiting at capacity on both admissions")
        except Exception:
            for name in ("mock", "client", "proxy", "coordinator"):
                path = root / f"{name}.log"
                if path.exists():
                    lines = path.read_text(errors="replace").splitlines()
                    print(name, "\n".join(line[:300] for line in lines[-8:]), file=sys.stderr)
            raise
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()
            for process in reversed(processes):
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                if process.stdin:
                    process.stdin.close()
            for log in logs:
                log.close()


if __name__ == "__main__":
    main()

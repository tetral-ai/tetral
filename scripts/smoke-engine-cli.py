#!/usr/bin/env python3
import argparse
import hashlib
import http.client
import json
import os
import platform
import queue
import re
import secrets
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from contextlib import contextmanager
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parent.parent
PORT_SPAN = 50
RESERVED_PORTS = range(7700, 7800)
DEFAULT_PORT_BASE = 9400
PROVIDER_PORT_OFFSET = 48
PROVIDER_REPLY_PORT_OFFSET = 49
MODEL = "anthropic/claude-opus-5-5"
PROVIDER_KEY_ID = "pfk_smoke_anthropic"
PROVIDER_KEY = "smoke-anthropic-platform-key"
ENGINE_PROGRAMS = ("tetral-server", "tetral-entry", "tetral-agent-controller", "tetral-agent-runtime", "tetral-script-host", "codex-code-mode-host")
TRANSPORT_LIMITS = {
    "metadata_json_bytes": 65536, "tool_input_json_bytes": 4194304, "execute_sse_json_bytes": 4259840,
    "stdin_utf8_bytes": 32768, "stdin_sse_json_bytes": 262144, "default_message_json_bytes": 65536,
    "helper_result_json_bytes": 262144, "drive_sync_json_bytes": 65536, "ordinary_tool_status_json_bytes": 327680,
    "drive_sync_report_json_bytes": 131072, "view_image_decoded_bytes": 10485760, "media_tool_status_json_bytes": 14680064,
}
CONTAINER_IMAGE = "ubuntu:24.04"
CONTAINER_PREFIX = "tetral-smoke-"
CONTAINER_BINARY = "/opt/tetral/tetral"
MCP_SERVER_NAME = "smoke"
NOT_EXECUTED = "The tool call was not executed"


class Failure(Exception):
    def __init__(self, what, seen, wanted):
        super().__init__(what)
        self.what, self.seen, self.wanted = what, seen, wanted


class Stopped(Exception):
    pass


class Secrets:
    def __init__(self):
        self.values = set()

    def add(self, value):
        if value and len(value) >= 6:
            self.values.add(value)
            self.values.add(urllib.parse.quote(value, safe=""))
        return value

    def mask(self, text):
        text = str(text)
        for value in sorted(self.values, key=len, reverse=True):
            text = text.replace(value, "<secret>")
        return text


class Evidence:
    def __init__(self, directory, hidden):
        directory.mkdir(parents=True, exist_ok=True)
        self.path = directory / "smoke-engine-cli.json"
        self.hidden = hidden
        self.record = {"started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "checks": [], "success": False}

    def write(self):
        text = self.hidden.mask(json.dumps(self.record, indent=2))
        partial = self.path.with_suffix(".json.partial")
        partial.write_text(text + "\n")
        os.replace(partial, self.path)


class Check:
    def __init__(self, name):
        self.name = name
        self.observed = {}
        self.summary = ""


class DatabaseAccount:
    QUERY_ENVIRONMENT = {"sslmode": "PGSSLMODE", "sslrootcert": "PGSSLROOTCERT"}

    def __init__(self, url, hidden):
        parts = urllib.parse.urlsplit(url)
        if parts.scheme not in ("postgres", "postgresql") or not parts.hostname:
            raise Failure("read TETRAL_TEST_DATABASE_URL", "a value that is not a postgres:// URL with a host", "postgres://user:password@host:port/database")
        self.host = parts.hostname
        self.port = str(parts.port or 5432)
        self.user = urllib.parse.unquote(parts.username or "")
        self.password = hidden.add(urllib.parse.unquote(parts.password or ""))
        self.database = urllib.parse.unquote(parts.path.lstrip("/")) or "postgres"
        self.query = dict(urllib.parse.parse_qsl(parts.query))
        unknown = sorted(set(self.query) - set(self.QUERY_ENVIRONMENT))
        if unknown:
            raise Failure("read TETRAL_TEST_DATABASE_URL", f"the query parameters {unknown}", f"only {sorted(self.QUERY_ENVIRONMENT)}")

    def environment(self, database=None):
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PGHOST": self.host, "PGPORT": self.port, "PGUSER": self.user,
               "PGPASSWORD": self.password, "PGDATABASE": database or self.database, "PGCONNECT_TIMEOUT": "10"}
        for name, value in self.query.items():
            env[self.QUERY_ENVIRONMENT[name]] = value
        return env

    def url_for(self, user, password, database):
        host = f"[{self.host}]" if ":" in self.host else self.host
        netloc = f"{urllib.parse.quote(user, safe='')}:{urllib.parse.quote(password, safe='')}@{host}:{self.port}"
        return urllib.parse.urlunsplit(("postgres", netloc, "/" + database, urllib.parse.urlencode(self.query), ""))


class ClientConnection:
    def __init__(self, smoke, instance, credential, key, label):
        self.smoke, self.instance, self.credential, self.key, self.label = smoke, instance, credential, key, label
        self.connection_id = None
        self.events = queue.Queue()
        self.problems = []
        self.sent = 0
        self.stream = None
        self.response = None
        self.reader = None

    def request(self, method, path, body=None, timeout=30):
        connection = http.client.HTTPConnection("127.0.0.1", self.smoke.port_base, timeout=timeout)
        headers = {"Authorization": "Bearer " + self.key}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        try:
            connection.request(method, path, body=data, headers=headers)
            answer = connection.getresponse()
            raw = answer.read()
        finally:
            connection.close()
        try:
            decoded = json.loads(raw)
        except ValueError:
            decoded = None
        return answer.status, decoded, raw.decode(errors="replace")

    def message_id(self, kind):
        self.sent += 1
        return f"{kind}_{self.sent}"

    def post(self, path, body):
        return self.request("POST", path, dict({"protocol_version": 1, "connection_id": self.connection_id}, **body))

    def open(self):
        query = urllib.parse.urlencode({"protocol_version": "1", "instance_id": self.instance, "credential_id": self.credential})
        self.stream = http.client.HTTPConnection("127.0.0.1", self.smoke.port_base, timeout=60)
        self.stream.request("GET", "/v1/client/events?" + query, headers={"Authorization": "Bearer " + self.key, "Accept": "text/event-stream"})
        self.response = self.stream.getresponse()
        if self.response.status != 200:
            body = self.response.read().decode(errors="replace")
            self.stream.close()
            return self.response.status, body
        connected = self.next_event()
        if connected.get("type") != "connected" or connected.get("payload", {}).get("resumed") is not False:
            raise Failure(f"{self.label}: open the client event stream", connected, "a first event connected with resumed false")
        self.connection_id = connected["connection_id"]
        return 200, connected

    def next_event(self):
        data = None
        while True:
            line = self.response.readline()
            if not line:
                raise EOFError("the event stream ended")
            line = line.decode().rstrip("\r\n")
            if line == "":
                if data is not None:
                    return json.loads(data)
                continue
            if line.startswith("data: "):
                data = line[len("data: "):]

    def ready(self, capabilities):
        body = {"message_id": "ready_" + self.connection_id, "os": "linux", "arch": platform.machine(), "cli_version": "1.0.0", "capabilities": capabilities}
        status, decoded, raw = self.post("/v1/client/ready", body)
        if status != 200 or not isinstance(decoded, dict) or decoded.get("accepted") is not True or decoded.get("message_id") != body["message_id"]:
            raise Failure(f"{self.label}: send ready", f"{status} {raw}", "200 with the ready's ACK")
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()
        return decoded

    def read(self):
        while True:
            try:
                event = self.next_event()
            except (OSError, EOFError, ValueError, http.client.HTTPException):
                return
            if event.get("type") == "heartbeat":
                status, _, raw = self.post("/v1/client/heartbeat", {"message_id": "hb_" + event["message_id"], "request_message_id": event["message_id"],
                                                                     "heartbeat_seq": event["payload"]["heartbeat_seq"]})
                if status != 200:
                    self.problems.append(f"heartbeat answered {status} {raw}")
                continue
            self.events.put(event)

    def disconnect(self):
        status, decoded, raw = self.post("/v1/client/disconnect", {"message_id": self.message_id("disconnect")})
        self.close()
        if status != 200 or not isinstance(decoded, dict) or decoded.get("accepted") is not True:
            raise Failure(f"{self.label}: disconnect", f"{status} {raw}", "200 with the disconnect's ACK")

    def close(self):
        if self.stream is not None and self.stream.sock is not None:
            try:
                self.stream.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        if self.reader is not None:
            self.reader.join(timeout=10)
        if self.stream is not None:
            self.stream.close()


class Smoke:
    def __init__(self, args):
        self.args = args
        self.hidden = Secrets()
        self.evidence = Evidence(Path(args.evidence_dir).resolve(), self.hidden)
        self.port_base = args.port_base
        self.teardown_steps = []
        self.started = []
        self.engine_pids = {}
        self.containers = []
        self.database = None
        self.role = None
        self.account = None
        self.work = None
        self.api_key = None
        self.agent = None
        self.clients = []

    def say(self, line):
        print(self.hidden.mask(line), flush=True)

    @contextmanager
    def check(self, name):
        check = Check(name)
        entry = {"check": name, "status": "running", "observed": check.observed}
        self.evidence.record["checks"].append(entry)
        self.evidence.write()
        began = time.monotonic()
        try:
            yield check
        except BaseException:
            entry["status"] = "failed"
            entry["seconds"] = round(time.monotonic() - began, 2)
            self.evidence.write()
            raise
        entry["status"] = "passed"
        entry["seconds"] = round(time.monotonic() - began, 2)
        self.evidence.write()
        self.say(f"ok {name} ({entry['seconds']:.1f} s): {check.summary}")

    def on_teardown(self, label, step):
        self.teardown_steps.append((label, step))

    def until(self, what, seconds, probe, wanted=None):
        deadline = time.monotonic() + seconds
        pause = 0.02
        while True:
            done, state = probe()
            if done:
                return state
            if time.monotonic() > deadline:
                raise Failure(what, state, f"{wanted} within {seconds} s" if wanted is not None else f"reached within {seconds} s")
            time.sleep(pause)
            pause = min(pause * 2, 0.25)

    def command(self, what, argv, env, stdin=None, timeout=120, cwd=None):
        try:
            done = subprocess.run(argv, env=env, input=stdin, capture_output=True, timeout=timeout, cwd=cwd)
        except subprocess.TimeoutExpired as expired:
            raise Failure(what, f"no exit within {timeout} s; output: {(expired.stdout or b'').decode(errors='replace')[-2000:]}", "an exit") from None
        output = (done.stdout + done.stderr).decode(errors="replace")
        if done.returncode != 0:
            raise Failure(what, f"exit {done.returncode}: {output[-4000:]}", "exit 0")
        return done.stdout.decode(errors="replace")

    def start_process(self, label, argv, env, stdin=None, cwd=None, first_line=False):
        log = open(self.work / "logs" / f"{label}.log", "wb")
        process = subprocess.Popen(argv, env=env, cwd=cwd, stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL,
                                   stdout=subprocess.PIPE if first_line else log, stderr=log, start_new_session=True)
        self.started.append((label, process))
        self.on_teardown(f"end {label}", lambda: self.end_process(process))
        if stdin is not None:
            process.stdin.write(stdin)
            process.stdin.close()
        lines = queue.Queue()
        if first_line:
            def copy():
                lines.put(process.stdout.readline().decode(errors="replace").strip())
                shutil.copyfileobj(process.stdout, log)
            threading.Thread(target=copy, daemon=True).start()
        return process, lines

    def end_process(self, process, grace=15):
        if process.poll() is not None:
            return
        self.signal_group(process.pid, signal.SIGTERM)
        try:
            process.wait(grace)
            return
        except subprocess.TimeoutExpired:
            self.signal_group(process.pid, signal.SIGKILL)
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            pass

    @staticmethod
    def signal_group(group, number):
        try:
            os.killpg(group, number)
        except (ProcessLookupError, PermissionError):
            pass

    @staticmethod
    def running(pid):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
        except OSError:
            return False
        return stat[stat.rindex(")") + 2] != "Z"

    def preflight(self):
        with self.check("preflight") as check:
            block = range(self.port_base, self.port_base + PORT_SPAN)
            if self.port_base < 1024 or block[-1] > 65535 or set(block) & set(RESERVED_PORTS):
                raise Failure("choose the port block", f"ports {block[0]} to {block[-1]}", "a block of 50 ports between 1024 and 65535 outside 7700 to 7799")
            busy = []
            for port in block:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    try:
                        probe.bind(("127.0.0.1", port))
                    except OSError:
                        busy.append(port)
            if busy:
                raise Failure("choose the port block", f"ports in use: {busy}", f"every port of {block[0]} to {block[-1]} free")
            for name in ("bun", "psql", "docker", "bwrap"):
                if shutil.which(name) is None:
                    raise Failure("find the tools", f"no {name} on PATH", f"{name} on PATH")
            image = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", CONTAINER_IMAGE], capture_output=True, text=True)
            if image.returncode != 0:
                raise Failure("find the container image", image.stderr.strip(), f"{CONTAINER_IMAGE} present on this host")
            engine_bin = Path(self.args.engine_bin).resolve()
            missing = [name for name in ENGINE_PROGRAMS if not os.access(engine_bin / name, os.X_OK)]
            if missing:
                raise Failure("find the Engine programs", f"{engine_bin} lacks {missing}", "every program of make build")
            for flag, value in (("--tetral", self.args.tetral), ("--mcp-server", self.args.mcp_server)):
                if not os.path.isabs(value) or not os.access(value, os.X_OK):
                    raise Failure("find the CLI programs", f"{flag} {value} is not an absolute path of an executable", f"{flag} naming a built program")
            if not (REPOSITORY / "integration" / "fakeprovider" / "node_modules" / "emulate").is_dir():
                raise Failure("find the fake provider's packages", "integration/fakeprovider/node_modules lacks emulate", "bun install --frozen-lockfile in integration/fakeprovider")
            url = os.environ.get("TETRAL_TEST_DATABASE_URL", "")
            if not url:
                raise Failure("read TETRAL_TEST_DATABASE_URL", "the variable unset", "the URL of a PostgreSQL account that may create databases and roles")
            self.account = DatabaseAccount(url, self.hidden)
            power = self.psql("SELECT rolsuper OR rolbypassrls, rolcreatedb OR rolsuper, rolcreaterole OR rolsuper FROM pg_roles WHERE rolname = current_user").strip()
            if power != "t\tt\tt":
                raise Failure("check the database account", f"reads past row-level security, creates databases, creates roles: {power}",
                              "t\tt\tt: an account that creates databases and roles and reads past row-level security, as a superuser does")
            check.observed.update({"port_base": self.port_base, "engine_bin": str(engine_bin), "tetral": self.args.tetral, "mcp_server": self.args.mcp_server})
            check.summary = f"ports {block[0]} to {block[-1]} free; tools, programs and the database account present"

    def psql(self, sql, database=None):
        return self.command("run psql", [shutil.which("psql"), "-X", "-q", "-v", "ON_ERROR_STOP=1", "-A", "-t", "-F", "\t", "-f", "-"],
                            self.account.environment(database), stdin=sql.encode(), timeout=60)

    def create_database(self):
        suffix = secrets.token_hex(5)
        self.role = f"tetral_smoke_{suffix}"
        self.database = f"tetral_smoke_{suffix}"
        password = self.hidden.add(secrets.token_hex(24))
        self.on_teardown("drop the database and its role", self.drop_database)
        self.psql(f"CREATE ROLE {self.role} LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION NOINHERIT PASSWORD '{password}';\n"
                  f"CREATE DATABASE {self.database} OWNER {self.role};\n"
                  f"REVOKE CONNECT, TEMPORARY ON DATABASE {self.database} FROM PUBLIC;\n"
                  f"GRANT CONNECT ON DATABASE {self.database} TO {self.role};\n")
        return self.hidden.add(self.account.url_for(self.role, password, self.database))

    def drop_database(self):
        self.psql(f"DROP DATABASE IF EXISTS {self.database} WITH (FORCE);\nDROP ROLE IF EXISTS {self.role};\n")

    def server_environment(self, database_url=None):
        env = {name: os.environ[name] for name in ("PATH", "HOME", "TMPDIR", "LANG") if name in os.environ}
        if database_url is not None:
            env["TETRAL_DATABASE_URL"] = database_url
        return env

    def server(self, what, *args, stdin=None, timeout=240):
        return self.command(what, [str(self.private_bin / "tetral-server"), "--home", str(self.home), *args],
                            self.server_environment(self.database_url), stdin=stdin, timeout=timeout)

    def engine_up(self):
        with self.check("engine up") as check:
            self.work = Path(tempfile.mkdtemp(prefix="tetral-smoke-"))
            self.on_teardown("remove the temporary directory", lambda: shutil.rmtree(self.work))
            (self.work / "logs").mkdir()
            self.database_url = self.create_database()
            self.private_bin = self.work / "bin"
            self.private_bin.mkdir(mode=0o700)
            engine_bin = Path(self.args.engine_bin).resolve()
            if (engine_bin.parent / "MANIFEST.json").exists():
                shutil.copy2(engine_bin.parent / "MANIFEST.json", self.work / "MANIFEST.json")
            for name in ENGINE_PROGRAMS:
                try:
                    os.link(engine_bin / name, self.private_bin / name)
                except OSError:
                    shutil.copy2(engine_bin / name, self.private_bin / name)
            self.command("bundle the Gateway with the fake provider's transport",
                         ["bun", str(REPOSITORY / "integration" / "fakeprovider" / "gateway" / "build.ts"), str(self.private_bin / "gateway.js")],
                         {name: os.environ[name] for name in ("PATH", "HOME", "TMPDIR") if name in os.environ}, cwd=REPOSITORY / "integration", timeout=300)
            self.entry_url = f"http://127.0.0.1:{self.port_base}"
            self.provider_url = f"http://127.0.0.1:{self.port_base + PROVIDER_PORT_OFFSET}"
            (self.private_bin / "provider-address").write_text(self.provider_url + "\n")
            _, lines = self.start_process("fake-provider", ["bun", str(REPOSITORY / "integration" / "fakeprovider" / "src" / "command.ts"),
                                                                    str(self.port_base + PROVIDER_PORT_OFFSET), str(self.port_base + PROVIDER_REPLY_PORT_OFFSET)],
                                                 {name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ}, first_line=True)
            try:
                line = lines.get(timeout=30)
            except queue.Empty:
                line = None
            if line != "ready " + self.provider_url:
                raise Failure("start the fake provider", line, "ready " + self.provider_url)
            self.home = self.work / "engine-home"
            self.server("tetral-server init", "init", "--port-base", str(self.port_base))
            self.on_teardown("stop the Engine", self.engine_down)
            stored = self.server("tetral-server provider-key add", "provider-key", "add", "anthropic", "--key-id", PROVIDER_KEY_ID, stdin=(PROVIDER_KEY + "\n").encode())
            if stored.strip() != f"provider key {PROVIDER_KEY_ID} stored":
                raise Failure("store the provider key", stored.strip(), f"provider key {PROVIDER_KEY_ID} stored")
            created = self.server("tetral-server workspace create", "workspace", "create", "smoke").strip().splitlines()
            self.api_key = self.hidden.add(created[-1].strip() if created else "")
            if not self.api_key or " " in self.api_key:
                raise Failure("create the workspace", "no key on the last line of its output", "the workspace's API key printed once")
            self.server("tetral-server start", "start")
            for pid_file in sorted((self.home / "run").glob("*.pid")):
                fields = pid_file.read_text().split()
                self.engine_pids[pid_file.stem] = (int(fields[0]), fields[1] if len(fields) > 1 else pid_file.stem)
            status, decoded, raw = self.call("GET", "/v1/agents")
            if status != 200:
                raise Failure("call the public address", f"{status} {raw}", "200")
            self.agent = self.expect("create the Agent", "POST", "/v1/agents", {"name": "smoke", "model": MODEL, "tools": [
                {"type": "tetral_agent_toolset", "default_config": {"permission_policy": {"type": "always_allow"}}}]})["id"]
            check.observed.update({"processes": sorted(self.engine_pids), "provider": self.provider_url, "database": self.database, "role": self.role})
            check.summary = f"{len(self.engine_pids)} processes of tetral-server start on a fresh database, the fake provider at {self.provider_url}"

    def engine_down(self):
        if (self.home / "run").exists():
            self.command("tetral-server stop", [str(self.private_bin / "tetral-server"), "--home", str(self.home), "stop"], self.server_environment(), timeout=180)
        for pid, program in self.engine_pids.values():
            try:
                named = Path(f"/proc/{pid}/comm").read_text().strip()
            except OSError:
                continue
            if self.running(pid) and named == program[:15]:
                os.kill(pid, signal.SIGKILL)

    def call(self, method, path, body=None, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port_base, timeout=30)
        sent = {"X-Api-Key": self.api_key}
        sent.update(headers or {})
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            sent["Content-Type"] = "application/json"
        try:
            connection.request(method, path, body=data, headers=sent)
            answer = connection.getresponse()
            raw = answer.read()
        finally:
            connection.close()
        try:
            decoded = json.loads(raw)
        except ValueError:
            decoded = None
        return answer.status, decoded, raw.decode(errors="replace")

    def expect(self, what, method, path, body=None, headers=None, want=(200, 201)):
        status, decoded, raw = self.call(method, path, body, headers)
        if status not in want:
            raise Failure(what, f"{status} {raw[:3000]}", f"status {' or '.join(map(str, want))}")
        return decoded

    def provider_control(self, method, path, body=None):
        parts = urllib.parse.urlsplit(self.provider_url)
        connection = http.client.HTTPConnection(parts.hostname, parts.port, timeout=30)
        try:
            connection.request(method, "/_control" + path, body=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"})
            answer = connection.getresponse()
            raw = answer.read().decode(errors="replace")
        finally:
            connection.close()
        return answer.status, raw

    def script_command(self, label, message, tool_input):
        for ident, answer in ((label + " calls", {"kind": "reply", "events": [{"type": "tool_call", "name": "exec_command", "arguments": tool_input}]}),
                              (label + " answers", {"kind": "reply", "events": [{"type": "text", "text": "Done."}]})):
            status, raw = self.provider_control("POST", "/expectations", {"id": ident, "contains": message, "answer": answer})
            if status != 200:
                raise Failure("script the fake provider", f"{status} {raw}", "200")

    def register(self, name, isolation):
        created = self.expect(f"register the instance {name}", "POST", "/v1/instances", {"name": name, "isolation": isolation, "credential": {}},
                              headers={"Idempotency-Key": f"smoke-{name}-{secrets.token_hex(4)}"})
        credential = created["credential"]
        self.hidden.add(credential.get("connection_key"))
        return credential["instance_id"], credential["id"], credential["connection_key"], credential["expires_at"]

    def instance(self, instance):
        return self.expect("read the instance", "GET", f"/v1/instances/{instance}")

    def await_online(self, instance, other_than=None):
        def probe():
            read = self.instance(instance)
            connection = read.get("connection") or {}
            return connection.get("state") == "online" and connection.get("id") != other_than, read
        return self.until(f"the instance {instance} shows a new online connection", 60, probe)

    def create_session(self, computers):
        created = self.expect("create the Session", "POST", "/v1/sessions", {"agent": self.agent, "vault_ids": [], "computers": computers})
        return created["id"], [computer["id"] for computer in created.get("computers", [])]

    def send(self, session, text):
        self.expect("send the message", "POST", f"/v1/sessions/{session}/events", {"events": [{"type": "user.message", "content": [{"type": "text", "text": text}]}]},
                    want=(200, 201, 202))

    def session_events(self, session):
        events, page = [], None
        while True:
            query = {"limit": "100"}
            if page:
                query["page"] = page
            listed = self.expect("list the Session's events", "GET", f"/v1/sessions/{session}/events?{urllib.parse.urlencode(query)}")
            events.extend(listed.get("data", []))
            page = listed.get("next_page")
            if not page:
                return events

    @staticmethod
    def outline(events):
        lines = []
        for event in events:
            kind = event.get("type")
            if kind == "agent.tool_result":
                text = "|".join(block.get("text", f"<{block.get('type')}>") for block in event.get("content", []))
                lines.append(f"{kind} {'error' if event.get('is_error') else 'ok'} {text}")
            elif kind == "session.error":
                failure = event.get("error") or {}
                lines.append(f"{kind} {failure.get('type')}: {failure.get('message')}")
            elif kind == "session.status_idle":
                lines.append(f"{kind} {(event.get('stop_reason') or {}).get('type')}")
            else:
                lines.append(kind)
        return lines

    def await_turn(self, session, turns, seconds=90):
        def probe():
            lines = self.outline(self.session_events(session))
            statuses = [line for line in lines if line.startswith("session.status_")]
            rests = lines.count("session.status_idle end_turn")
            return rests == turns and statuses and statuses[-1] == "session.status_idle end_turn", lines
        return self.until(f"turn {turns} of the Session {session} rests idle", seconds, probe)

    @staticmethod
    def results(lines):
        return [line[len("agent.tool_result "):] for line in lines if line.startswith("agent.tool_result ")]

    def mcp_rows(self, instance):
        if not re.fullmatch(r"[A-Za-z0-9_]+", instance):
            raise Failure("read the tool lists", instance, "an instance ID of letters, digits and underscores")
        rows = self.psql(f"SELECT server FROM instance_mcp_tool_lists WHERE instance_id = '{instance}' ORDER BY server", database=self.database)
        return [row for row in rows.splitlines() if row]

    def older_client(self, instance, credential, key, check):
        client = ClientConnection(self, instance, credential, key, "the older client")
        status, opened = client.open()
        if status != 200:
            raise Failure("open the older client's event stream", f"{status} {opened}", "200 and connected: the CLI's connection ended when it stopped")
        self.clients.append(client)
        capabilities = {"session_preparation": True, "drives": {"mount": False}, "tool_execution": {
            "schema_version": 1, "tools": ["exec_command", "edit", "view_image"], "controls": ["stdin", "cancel"], "sandbox_policy_versions": [1],
            "network_modes": ["disabled", "direct"], "limits": TRANSPORT_LIMITS}, "local_mcp": {"schema_version": 1}}
        granted = client.ready(capabilities)
        online = self.await_online(instance)
        check.observed["older_client_ready"] = {"local_mcp": capabilities["local_mcp"], "valid_for_ms": granted.get("valid_for_ms"),
                                                "accepted_local_mcp": (online["connection"].get("capabilities") or {}).get("local_mcp")}
        return client

    def mcp_row_details(self, instance):
        self.mcp_rows(instance)
        rows = self.psql(f"SELECT server, error_json, tools_json FROM instance_mcp_tool_lists WHERE instance_id = '{instance}' ORDER BY server", database=self.database)
        details = []
        for row in rows.splitlines():
            server, error, tools = row.split("\t")
            details.append({"server": server, "error": json.loads(error), "tools": [tool.get("name") for tool in json.loads(tools)]})
        return details

    def tetral_environment(self, home):
        env = {name: os.environ[name] for name in ("PATH", "HOME", "LANG") if name in os.environ}
        env["TETRAL_HOME"] = str(home)
        return env

    def tetral(self, what, home, *args, stdin=None):
        output = self.command(what, [self.args.tetral, *args], self.tetral_environment(home), stdin=stdin, timeout=60)
        try:
            return json.loads(output)
        except ValueError:
            raise Failure(what, output[-2000:], "one JSON result object on stdout") from None

    @staticmethod
    def bootstrap(server_url, instance, credential, key, expires_at):
        return json.dumps({"server_url": server_url, "instance_id": instance, "credential_id": credential, "connection_key": key, "expires_at": expires_at}).encode()

    def log_tail(self, label):
        try:
            return self.hidden.mask((self.work / "logs" / f"{label}.log").read_text(errors="replace")[-3000:])
        except OSError:
            return "no log"

    def await_cli_online(self, instance, process, label, other_than=None):
        def probe():
            if process.poll() is not None:
                raise Failure(f"{label} connects", f"the process exited with {process.returncode}: {self.log_tail(label)}", "a running App Server")
            read = self.instance(instance)
            connection = read.get("connection") or {}
            return connection.get("state") == "online" and connection.get("id") != other_than, read
        return self.until(f"{label}: the instance {instance} shows a new online connection", 60, probe)

    def start_host_cli(self, label, home):
        process, _ = self.start_process(label, [self.args.tetral, "run"], self.tetral_environment(home))
        return process

    def stop_host_cli(self, label, home, process):
        stopped = self.tetral("tetral stop", home, "stop")
        if stopped != {}:
            raise Failure("tetral stop", stopped, {})
        try:
            code = process.wait(30)
        except subprocess.TimeoutExpired:
            raise Failure(f"{label} exits after tetral stop", "still running after 30 s", "an exit") from None
        if code != 0:
            raise Failure(f"{label} exits after tetral stop", f"exit {code}: {self.log_tail(label)}", "exit 0")

    def remove_cli_temporary_files(self, home):
        if not home.exists():
            return
        digest = hashlib.sha256(os.path.realpath(home).encode()).hexdigest()
        removed = self.evidence.record.setdefault("cli_files_removed_from_tmp", [])
        for path in (Path(f"/tmp/tetral-sock-{os.getuid()}/{digest[:16]}.sock"), Path(f"/tmp/tetral-{digest[:8]}")):
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
                removed.append(str(path))
            elif path.exists() or path.is_symlink():
                path.unlink()
                removed.append(str(path))

    def docker_environment(self):
        return {name: os.environ[name] for name in ("PATH", "HOME", "DOCKER_HOST", "DOCKER_CONFIG", "DOCKER_CONTEXT") if name in os.environ}

    def container_name(self):
        name = CONTAINER_PREFIX + secrets.token_hex(5)
        self.containers.append(name)
        self.on_teardown(f"remove the container {name}",
                         lambda: subprocess.run(["docker", "rm", "--force", name], env=self.docker_environment(), capture_output=True, timeout=60))
        return name

    def in_container(self, name, *argv):
        done = subprocess.run(["docker", "exec", name, *argv], env=self.docker_environment(), capture_output=True, text=True, timeout=60)
        return done.returncode, done.stdout.strip(), done.stderr.strip()

    def await_instance_request(self, computer):
        def probe():
            listed = self.expect("list the instance requests", "GET", "/v1/instance_requests")["data"]
            return [entry for entry in listed if entry["computer_id"] == computer], listed
        found = self.until(f"the Engine asks for a machine for the computer {computer}", 60, probe)
        return [entry for entry in found if entry["computer_id"] == computer][0]

    def strict_mode(self):
        with self.check("strict mode") as check:
            instance, credential, key, expires = self.register("strict", "sandboxed")
            home = self.work / "strict-home"
            self.on_teardown("remove the strict CLI's socket and task parent", lambda: self.remove_cli_temporary_files(home))
            configured = self.tetral("tetral configure --from-stdin", home, "configure", "--from-stdin", stdin=self.bootstrap(self.entry_url, instance, credential, key, expires))
            if configured != {}:
                raise Failure("tetral configure --from-stdin", configured, {})
            process = self.start_host_cli("tetral-strict-1", home)
            online = self.await_cli_online(instance, process, "tetral-strict-1")
            execution = (online["connection"].get("capabilities") or {}).get("tool_execution") or {}
            if execution.get("isolation", "sandboxed") != "sandboxed" or not {"disabled", "direct"} <= set(execution.get("network_modes", [])):
                raise Failure("read the strict CLI's accepted ready", execution, "no container isolation and the network modes disabled and direct")
            project = self.work / "strict-project"
            project.mkdir()
            outside = self.work / "outside"
            outside.mkdir()
            (outside / "writable").write_text("the smoke writes here itself\n")
            (outside / "writable").unlink()
            escaped = outside / "escaped.txt"
            command = (f"printf 'inside-%s\\n' \"$((40+2))\" > note.txt && cat note.txt && "
                       f"if printf x > {shlex.quote(str(escaped))}; then echo \"outside-$((1+1))-written\"; else echo \"outside-$((1+1))-refused\"; fi")
            session, computers = self.create_session([{"instance_id": instance, "working_directory": str(project)}])
            self.script_command("strict", "smoke strict mode", {"cmd": command, "computer_id": computers[0]})
            self.send(session, "smoke strict mode")
            lines = self.await_turn(session, 1)
            results = self.results(lines)
            note = (project / "note.txt").read_text() if (project / "note.txt").exists() else None
            seen = {"results": results, "note.txt": note, "escaped.txt exists": escaped.exists()}
            if (len(results) != 1 or not results[0].startswith("ok ") or "inside-42" not in results[0] or "outside-2-refused" not in results[0]
                    or "outside-2-written" in results[0] or note != "inside-42\n" or escaped.exists()):
                raise Failure("run the model's command in the strict sandbox", seen,
                              "one ok result holding inside-42 and outside-2-refused, note.txt holding inside-42, and no escaped.txt")
            check.observed.update({"instance": instance, "cli_version": online.get("cli_version"), "connection": online["connection"]["state"],
                                   "accepted_tool_execution": {k: v for k, v in execution.items() if k != "limits"}, "command": command,
                                   "result": results[0], "note.txt": note, "escaped.txt exists": False})
            check.summary = f"ready {execution.get('network_modes')} without container isolation; inside-42 written, the write outside refused: {results[0]!r}"
            self.strict = {"instance": instance, "credential": credential, "key": key, "home": home, "process": process, "connection": online["connection"]["id"]}

    def without_bubblewrap(self):
        with self.check("no bubblewrap, no container switch") as check:
            instance, credential, key, expires = self.register("no-bwrap", "sandboxed")
            shared = self.work / "no-bwrap-work"
            shared.mkdir()
            name = self.container_name()
            argv = ["docker", "run", "--rm", "-i", "--name", name, "--network", "host", "--security-opt", "apparmor=unconfined",
                    "--user", f"{os.getuid()}:{os.getgid()}", "--env", "HOME=/tmp", "--env", "TETRAL_HOME=/tmp/tetral-state",
                    "--volume", f"{self.args.tetral}:{CONTAINER_BINARY}:ro", "--volume", f"{shared}:/work", CONTAINER_IMAGE, CONTAINER_BINARY, "run", "--from-stdin"]
            process, _ = self.start_process("tetral-no-bwrap", argv, self.docker_environment(), stdin=self.bootstrap(self.entry_url, instance, credential, key, expires))
            online = self.await_cli_online(instance, process, "tetral-no-bwrap")
            execution = (online["connection"].get("capabilities") or {}).get("tool_execution") or {}
            _, bwrap, _ = self.in_container(name, "sh", "-c", "command -v bwrap || true")
            if bwrap:
                raise Failure("look for bwrap in the container", bwrap, "none")
            session, computers = self.create_session([{"instance_id": instance, "working_directory": "/work"}])
            self.script_command("no bwrap", "smoke without bubblewrap", {"cmd": "touch /work/ran-without-sandbox && echo \"ran-$((3+4))\"", "computer_id": computers[0]})
            self.send(session, "smoke without bubblewrap")
            lines = self.await_turn(session, 1)
            results = self.results(lines)
            errors = [line for line in lines if line.startswith("session.error ")]
            made = (shared / "ran-without-sandbox").exists()
            if (len(results) != 1 or not results[0].startswith("error " + NOT_EXECUTED) or "ran-7" in results[0]
                    or not any(line.startswith("session.error computer_sandbox_error") for line in errors) or made):
                raise Failure("refuse the model's command without bubblewrap", {"results": results, "session_errors": errors, "file made": made},
                              f"one error result starting {NOT_EXECUTED!r}, a session.error computer_sandbox_error, and no file made")
            check.observed.update({"instance": instance, "container": name, "bwrap in the container": None,
                                   "accepted_tool_execution": {k: v for k, v in execution.items() if k != "limits"},
                                   "result": results[0], "session_errors": errors, "file made": made})
            check.summary = f"refused: {results[0]!r}; {errors[0]!r}; no file made"

    def container_mode(self):
        with self.check("container mode") as check:
            session, computers = self.create_session([{"working_directory": "/srv/smoke"}])
            self.script_command("container", "smoke container mode", {"cmd": "printf 'container-%s\\n' \"$((6*7))\"", "computer_id": computers[0]})
            self.send(session, "smoke container mode")
            request = self.await_instance_request(computers[0])
            claimed = self.expect("claim the instance request", "POST", f"/v1/instance_requests/{request['id']}/claim", {"worker_id": "smoke-controller"})
            bootstrap = claimed["bootstrap"]
            self.hidden.add(bootstrap.get("connection_key"))
            directory = claimed["working_directory"]
            if directory != "/srv/smoke" or claimed["networking"] != {"type": "unrestricted"} or not bootstrap.get("connection_key"):
                raise Failure("read the claim", {"working_directory": directory, "networking": claimed["networking"], "connection key": bool(bootstrap.get("connection_key"))},
                              {"working_directory": "/srv/smoke", "networking": {"type": "unrestricted"}, "connection key": True})
            name = self.container_name()
            argv = ["docker", "run", "--rm", "-i", "--name", name, "--network", "host", "--security-opt", "apparmor=unconfined", "--env", "HOME=/root",
                    "--volume", f"{self.args.tetral}:{CONTAINER_BINARY}:ro", CONTAINER_IMAGE,
                    "/bin/sh", "-c", f"mkdir -p {shlex.quote(directory)} && exec {CONTAINER_BINARY} run --container --credentials-from-stdin"]
            stdin = self.bootstrap(bootstrap["server_url"], bootstrap["instance_id"], bootstrap["credential_id"], bootstrap["connection_key"], bootstrap["expires_at"])
            process, _ = self.start_process("tetral-container", argv, self.docker_environment(), stdin=stdin)
            online = self.await_cli_online(bootstrap["instance_id"], process, "tetral-container")
            capabilities = online["connection"].get("capabilities") or {}
            execution = capabilities.get("tool_execution") or {}
            if execution.get("isolation") != "container_permissive" or execution.get("network_modes") != ["direct"]:
                raise Failure("read the container CLI's accepted ready", execution, "isolation container_permissive and network_modes [\"direct\"]")
            lines = self.await_turn(session, 1)
            results = self.results(lines)
            if len(results) != 1 or not results[0].startswith("ok ") or "container-42" not in results[0]:
                raise Failure("run the model's command in the container", lines, "one ok result holding container-42")
            listed = self.in_container(name, "ls", "-A", "/root/.tetral")
            credentials = self.in_container(name, "ls", "-A", "/root/.tetral/credentials")
            under_root = self.in_container(name, "find", "/root/.tetral", "-name", "credentials.json")
            anywhere = self.in_container(name, "find", "/", "-xdev", "-name", "credentials.json")
            if listed[0] != 0 or not listed[1] or under_root[:2] != (0, "") or anywhere[1] != "":
                raise Failure("look for credentials.json in the container", {"state root": listed, "under the state root": under_root, "anywhere": anywhere},
                              "a state root that exists and no credentials.json under it or anywhere on the container's file system")
            check.observed.update({"request": {k: request[k] for k in ("id", "kind", "state", "session_id", "computer_id")}, "server_url": bootstrap["server_url"],
                                   "working_directory": directory, "networking": claimed["networking"], "container": name, "instance": bootstrap["instance_id"],
                                   "accepted_tool_execution": {k: v for k, v in execution.items() if k != "limits"},
                                   "accepted_local_mcp": capabilities.get("local_mcp"), "result": results[0],
                                   "state root entries": listed[1].split("\n"),
                                   "credentials directory entries": [entry for entry in credentials[1].split("\n") if entry], "credentials.json found": []})
            check.summary = (f"claimed {directory} with {claimed['networking']['type']} networking; ready container_permissive {execution['network_modes']}, "
                             f"local_mcp {json.dumps(capabilities.get('local_mcp'))}; {results[0]!r}; no credentials.json")

    def https_without_certificates(self):
        with self.check("an https Engine address without CA certificates") as check:
            instance, credential, key, expires = self.register("no-certificates", "sandboxed")
            name = self.container_name()
            common = ["docker", "run", "--rm", "-i", "--network", "host", "--security-opt", "apparmor=unconfined",
                      "--user", f"{os.getuid()}:{os.getgid()}", "--env", "HOME=/tmp", "--env", "TETRAL_HOME=/tmp/tetral-state"]
            listed = subprocess.run([*common, CONTAINER_IMAGE, "/bin/sh", "-c", "ls -A /etc/ssl/certs 2>/dev/null | wc -l"],
                                    env=self.docker_environment(), capture_output=True, text=True, timeout=120)
            url = "https://" + self.entry_url.split("://", 1)[1]
            try:
                done = subprocess.run([*common, "--name", name, "--volume", f"{self.args.tetral}:{CONTAINER_BINARY}:ro", CONTAINER_IMAGE, CONTAINER_BINARY, "run", "--from-stdin"],
                                      env=self.docker_environment(), input=self.bootstrap(url, instance, credential, key, expires), capture_output=True, timeout=30)
            except subprocess.TimeoutExpired:
                raise Failure("start tetral with an https address and no CA certificates", "no exit within 30 s", "an exit with an error") from None
            stdout, stderr = (self.hidden.mask(text.decode(errors="replace")) for text in (done.stdout, done.stderr))
            try:
                error = json.loads(stdout)["error"]
            except (ValueError, KeyError, TypeError):
                error = {}
            if (listed.stdout.strip() != "0" or done.returncode != 1 or "panicked" in stderr or error.get("code") != "io_failed"
                    or "CA certificates" not in error.get("message", "")):
                raise Failure("start tetral with an https address and no CA certificates",
                              {"certificates in the image": listed.stdout.strip(), "exit": done.returncode, "stdout": stdout[-2000:], "stderr": stderr[-2000:]},
                              "an image with no certificate, exit 1 and one io_failed error naming the CA certificates, with no panic")
            check.observed.update({"container": name, "certificates in the image": 0, "server_url": url, "exit": done.returncode, "error": error, "stderr": stderr})
            check.summary = f"exit {done.returncode}, {error['code']}: {error['message']!r}"

    def local_mcp_sync(self):
        with self.check("local MCP sync") as check:
            strict = self.strict
            instance, home = strict["instance"], strict["home"]
            self.stop_host_cli("tetral-strict-1", home, strict["process"])
            scenario = self.work / "mcp" / "scenario.json"
            scenario.parent.mkdir()
            scenario.write_text(json.dumps({"pages": [{"cursor": None, "result": {"tools": [{"name": "echo", "inputSchema": {"type": "object"}}]}}]}))
            added = self.tetral("tetral mcp add", home, "mcp", "add", MCP_SERVER_NAME, "--", self.args.mcp_server, str(scenario))
            listed = self.tetral("tetral mcp list", home, "mcp", "list")
            if added != {} or list(listed.get("servers", {})) != [MCP_SERVER_NAME]:
                raise Failure("tetral mcp add", {"add": added, "list": listed}, f"{{}} and a list of {MCP_SERVER_NAME} alone")
            process = self.start_host_cli("tetral-strict-2", home)
            online = self.await_cli_online(instance, process, "tetral-strict-2", other_than=strict["connection"])
            named = (online["connection"].get("capabilities") or {}).get("local_mcp")
            wanted = [{"server": MCP_SERVER_NAME, "error": None, "tools": ["echo"]}]
            added_rows = self.until("the server's tool list is stored", 60, lambda: (self.mcp_row_details(instance) == wanted, self.mcp_row_details(instance)), wanted)
            if named != {"schema_version": 1, "servers": [MCP_SERVER_NAME]}:
                raise Failure("read the CLI's ready after mcp add", named, {"schema_version": 1, "servers": [MCP_SERVER_NAME]})
            self.stop_host_cli("tetral-strict-2", home, process)
            older = self.older_client(instance, strict["credential"], strict["key"], check)
            kept = self.mcp_rows(instance)
            older_connection = older.connection_id
            older.disconnect()
            if kept != [MCP_SERVER_NAME]:
                raise Failure("read the rows after the older client's ready", kept, [MCP_SERVER_NAME])
            removed = self.tetral("tetral mcp remove", home, "mcp", "remove", MCP_SERVER_NAME)
            if removed != {}:
                raise Failure("tetral mcp remove", removed, {})
            process = self.start_host_cli("tetral-strict-3", home)
            online = self.await_cli_online(instance, process, "tetral-strict-3", other_than=older_connection)
            emptied = (online["connection"].get("capabilities") or {}).get("local_mcp")
            rows = self.until("the instance holds no tool list", 30, lambda: (self.mcp_rows(instance) == [], self.mcp_rows(instance)), [])
            registration = self.instance(instance)["registration_state"]
            if emptied != {"schema_version": 1, "servers": []} or registration != "active":
                raise Failure("read the CLI's ready after mcp remove", {"local_mcp": emptied, "registration_state": registration},
                              {"local_mcp": {"schema_version": 1, "servers": []}, "registration_state": "active"})
            check.observed.update({"instance": instance, "mcp list": listed, "after add": {"ready local_mcp": named, "rows": added_rows},
                                   "after the older client": {"rows": kept}, "after remove": {"ready local_mcp": emptied, "rows": rows},
                                   "registration_state": registration})
            check.summary = (f"add: ready {json.dumps(named)}, rows {[row['server'] for row in added_rows]}; older ready without servers: rows {kept}; "
                             f"remove: ready {json.dumps(emptied)}, rows {rows}; instance {registration}")

    def scripted_requests_only(self):
        with self.check("the fake provider saw only scripted requests") as check:
            status, raw = self.provider_control("GET", "/state?without=bodies")
            state = json.loads(raw)
            problems = [problem for client in self.clients for problem in client.problems]
            if status != 200 or state["violations"] or state["unmet"] or problems:
                raise Failure("read the fake provider's state", {"violations": state.get("violations"), "unmet": state.get("unmet"), "client_problems": problems}, "none")
            check.observed["arrived"] = len(state["arrivals"])
            check.summary = f"{len(state['arrivals'])} requests, no violation, every expectation met"

    def teardown(self):
        failures = []
        for label, step in reversed(self.teardown_steps):
            try:
                step()
            except Failure as failure:
                failures.append(f"{label}: {failure.seen}")
            except Exception as error:
                failures.append(f"{label}: {type(error).__name__}: {error}")
        left = []
        for label, process in self.started:
            if self.running(process.pid):
                left.append(f"process {label} {process.pid}")
        for name, (pid, program) in self.engine_pids.items():
            if self.running(pid):
                left.append(f"process {name} {pid}")
        for name in self.containers:
            listed = subprocess.run(["docker", "ps", "-a", "--filter", f"name=^/{name}$", "--format", "{{.Names}}"], capture_output=True, text=True)
            if listed.stdout.strip():
                left.append(f"container {name}")
        if self.account is not None and self.role is not None:
            try:
                found = self.psql(f"SELECT 'database ' || datname FROM pg_database WHERE datname = '{self.database}' "
                                  f"UNION ALL SELECT 'role ' || rolname FROM pg_roles WHERE rolname = '{self.role}'")
                left.extend(line for line in found.splitlines() if line)
            except Failure as failure:
                left.append(f"the database could not be checked: {failure.seen}")
        if self.work is not None and self.work.exists():
            left.append(f"directory {self.work}")
        self.evidence.record["teardown"] = {"failures": failures, "left": left}
        return failures, left


def run(smoke):
    smoke.preflight()
    smoke.engine_up()
    smoke.strict_mode()
    smoke.without_bubblewrap()
    smoke.container_mode()
    smoke.https_without_certificates()
    smoke.local_mcp_sync()
    smoke.scripted_requests_only()


def main():
    parser = argparse.ArgumentParser(description="Release smoke of the real Engine against the real Linux tetral; see docs/testing.md.")
    parser.add_argument("--engine-bin", required=True)
    parser.add_argument("--tetral", required=True)
    parser.add_argument("--mcp-server", required=True)
    parser.add_argument("--port-base", type=int, default=DEFAULT_PORT_BASE)
    parser.add_argument("--evidence-dir", required=True)
    args = parser.parse_args()
    smoke = Smoke(args)

    def stop(number, _frame):
        raise Stopped(f"stopped by {signal.Signals(number).name}")

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    began = time.monotonic()
    code = 1
    try:
        run(smoke)
        code = 0
    except Failure as failure:
        smoke.evidence.record["error"] = {"what": failure.what, "seen": failure.seen, "wanted": failure.wanted}
        smoke.say(f"FAIL {failure.what}\n  seen:   {failure.seen}\n  wanted: {failure.wanted}")
    except Stopped as stopped:
        smoke.evidence.record["error"] = {"what": str(stopped)}
        smoke.say(f"FAIL {stopped}")
    except Exception as error:
        smoke.evidence.record["error"] = {"what": f"{type(error).__name__}: {error}"}
        smoke.say(f"FAIL {type(error).__name__}: {error}")
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if code != 0 and smoke.work is not None and (smoke.work / "logs").exists():
            kept = smoke.evidence.path.parent / "logs"
            kept.mkdir(exist_ok=True)
            for log in list((smoke.work / "logs").glob("*.log")) + list((smoke.work / "engine-home" / "logs").glob("*.log")):
                (kept / log.name).write_text(smoke.hidden.mask(log.read_text(errors="replace")))
        failures, left = smoke.teardown()
        if failures or left:
            code = 1
            smoke.say(f"FAIL teardown\n  failures: {failures}\n  left: {left}")
        else:
            smoke.say("ok teardown: no process, container, database, role or directory of the smoke is left")
        smoke.evidence.record["success"] = code == 0
        smoke.evidence.record["seconds"] = round(time.monotonic() - began, 2)
        smoke.evidence.write()
    sys.exit(code)


if __name__ == "__main__":
    main()

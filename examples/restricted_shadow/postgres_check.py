"""Integration test against a disposable, real PostgreSQL server; no mock DB."""
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
from time import time

from foundry_lost_receipt_demo.shadow import SQLiteEvidenceStore
from foundry_lost_receipt_demo.tool import WriteTool


def require(condition, label):
    if not condition:
        raise RuntimeError(label)
    print("PASS:", label, flush=True)


def check_network():
    interfaces = {row.split(":", 1)[0].strip()
                  for row in Path("/proc/net/dev").read_text().splitlines()[2:]}
    require(interfaces == {"lo"}, "test namespace has only loopback")
    import errno
    for family, address in [(socket.AF_INET, ("192.0.2.1", 5432)),
                            (socket.AF_INET6, ("2001:db8::1", 5432, 0, 0))]:
        with socket.socket(family, socket.SOCK_STREAM) as probe:
            probe.settimeout(1)
            result = probe.connect_ex(address)
            require(result in (errno.ENETUNREACH, errno.EADDRNOTAVAIL),
                    f"kernel refused external {address[0]}: {errno.errorcode.get(result)}")


def run(bin_dir, share_dir, path):
    data = path / "pgdata"
    with socket.socket() as available:
        available.bind(("127.0.0.1", 0))
        port = available.getsockname()[1]
    writer_key = "writer_" + secrets.token_hex(16)
    reader_key = "reader_" + secrets.token_hex(16)
    payload = "payload_" + secrets.token_hex(16)
    safe_env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C", "HOME": str(path),
                "PGCONNECT_TIMEOUT": "2"}

    def executable(name):
        return str(bin_dir / name)

    def admin_process(name, *args):
        return subprocess.run([executable(name), *args], check=True, env=safe_env,
                              capture_output=True, text=True, timeout=25)

    def sql(command, role="owner", key=None, timeout=4, check=True):
        env = dict(safe_env)
        if key:
            env["PGPASSWORD"] = key
        return subprocess.run(
            [executable("psql"), "-X", "-w", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1",
             "-v", "VERBOSITY=verbose", "-h", "127.0.0.1", "-p", str(port), "-U", role, "-d", "postgres",
             "-c", command],
            check=check, env=env, capture_output=True, text=True, timeout=timeout,
        )

    admin_process("initdb", "-D", str(data), "-L", str(share_dir), "-U", "owner",
                  "--auth-local=reject", "--auth-host=trust", "--no-locale", "-E", "UTF8")
    with (data / "postgresql.conf").open("a") as config:
        config.write(f"\nlisten_addresses = '127.0.0.1'\nport = {port}\nunix_socket_directories = ''\n")
    (data / "pg_hba.conf").write_text(
        "host all owner 127.0.0.1/32 trust\nhost all all 127.0.0.1/32 scram-sha-256\n")
    try:
        admin_process("pg_ctl", "-D", str(data), "-l", str(path / "postgres.log"), "-w", "start")
    except subprocess.CalledProcessError as error:
        print(error.stderr, file=sys.stderr)
        if (path / "postgres.log").exists():
            print((path / "postgres.log").read_text(), file=sys.stderr)
        raise
    try:
        print(sql("SELECT version();").stdout.strip())
        require(sql("SHOW listen_addresses;").stdout.strip() == "127.0.0.1",
                "PostgreSQL is listening only on IPv4 loopback")
        sql(f"""
            CREATE ROLE writer LOGIN PASSWORD '{writer_key}';
            CREATE ROLE reader LOGIN PASSWORD '{reader_key}';
            REVOKE CONNECT, TEMP ON DATABASE postgres FROM PUBLIC;
            GRANT CONNECT ON DATABASE postgres TO writer, reader;
            CREATE SCHEMA internal;
            CREATE TABLE internal.orders (
                id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                action text NOT NULL, attempt text NOT NULL, payload text NOT NULL
            );
            GRANT USAGE ON SCHEMA internal TO writer, reader;
            GRANT INSERT ON internal.orders TO writer;
            GRANT SELECT (id, action, attempt) ON internal.orders TO reader;
        """)
        bad_auth = sql("SELECT current_user", role="reader", key="incorrect", check=False)
        require(bad_auth.returncode != 0 and "password authentication failed" in bad_auth.stderr,
                "reader requires valid SCRAM credentials")
        for query in ("INSERT INTO internal.orders(action,attempt,payload) VALUES ('x','x','x')",
                      "UPDATE internal.orders SET payload='x'",
                      "DELETE FROM internal.orders",
                      "SELECT payload FROM internal.orders"):
            denied = sql(query, role="reader", key=reader_key, check=False)
            require(denied.returncode != 0 and "42501" in denied.stderr,
                    "reader denied " + query.split()[0] + (" of payload" if query.startswith("SELECT") else ""))

        dispatches = []
        evidence_path = path / "evidence.sqlite"
        adapter_queries = []

        def write(*, action, attempt, scenario):
            dispatches.append((action, attempt))
            # Inputs to this fixture are fixed literals, not external data.
            insert = (f"INSERT INTO internal.orders(action,attempt,payload) "
                      f"VALUES ('{action}','{attempt}','{payload}');")
            if scenario == "success":
                return sql(insert + " SELECT 'original-result';", "writer", writer_key)
            if scenario == "after_commit":
                # A single simple-query message yields no completed command to
                # psql before the tail returns, but the explicit COMMIT is real.
                query = "BEGIN; " + insert + " COMMIT; SELECT pg_sleep(8);"
            else:
                # The statement timeout rolls back the insert before COMMIT,
                # and the wrapper gets no receipt. Foundry must not infer that.
                query = ("BEGIN; SET LOCAL statement_timeout='1500ms'; " + insert
                         + " SELECT pg_sleep(8); COMMIT;")
            return sql(query, "writer", writer_key, timeout=0.9)

        def readback_for(action):
            def readback(prior):
                adapter_queries.append(action)
                rows = sql(
                    f"""SELECT COALESCE(json_agg(json_build_object('id',id,'attempt',attempt)),
                        '[]'::json) FROM internal.orders WHERE action='{action}';""",
                    "reader", reader_key,
                )
                for row in json.loads(rows.stdout):
                    if row["attempt"] in prior:
                        yield dict(action_id=action, attempt_id=row["attempt"],
                                   source="destination", signal="landed", reliable=True,
                                   delivery_id=str(row["id"]), evidence_id=f"pg-order-{row['id']}",
                                   observed_as_of=time())
            return readback

        for scenario, expected, count in (("success", "LANDED", 1),
                                          ("after_commit", "LANDED", 1),
                                          ("no_commit", "UNKNOWN", 0)):
            untouched = []
            def original(**kwargs):
                try:
                    result = write(**kwargs)
                except subprocess.TimeoutExpired as error:
                    untouched.append(error)
                    raise
                untouched.append(result)
                return result
            with SQLiteEvidenceStore(evidence_path) as store:
                tool = WriteTool(store, original, readback=readback_for(scenario), guard=False)
                try:
                    result = tool.invoke(scenario, "attempt-1", action=scenario,
                                         attempt="attempt-1", scenario=scenario)
                except subprocess.TimeoutExpired as error:
                    require(scenario != "success" and error is untouched[0],
                            scenario + ": real client deadline raised the original exception")
                else:
                    require(scenario == "success" and result is untouched[0]
                            and result.stdout.strip() == "original-result",
                            "success: original normal response returned without alteration")
                prior_queries = len(adapter_queries)
                require(tool.check(scenario, refresh=False).state == "UNKNOWN"
                        and len(adapter_queries) == prior_queries,
                        scenario + ": no synchronous readback; UNKNOWN from stored metadata alone")
            with SQLiteEvidenceStore(evidence_path) as store:
                verdict = WriteTool(store, original, readback=readback_for(scenario)).check(scenario)
                require(verdict.state == expected, scenario + ": real readback verdict " + expected)
            actual = sql(f"SELECT count(*) FROM internal.orders WHERE action='{scenario}';")
            require(int(actual.stdout) == count, f"{scenario}: {count} committed PostgreSQL rows")

        require(len(dispatches) == 3 and len(set(dispatches)) == 3,
                "three requested dispatches, no extra dispatch or retry")
        require(int(sql("SELECT count(*) FROM internal.orders;").stdout) == 2,
                "two total durable PostgreSQL rows; no side effects from denied controls")
        with sqlite3.connect(evidence_path) as db:
            require(db.execute("SELECT COUNT(*) FROM invocations").fetchone()[0] == 3
                    and db.execute("SELECT COUNT(*) FROM evidence").fetchone()[0] == 2,
                    "SQLite contains three invocations and two confirmed proofs")
            require(not db.execute("SELECT 1 FROM sqlite_master WHERE name='guarded_intents'").fetchone(),
                    "guard was not activated")
        require(all(marker.encode() not in file.read_bytes()
                    for marker in (writer_key, reader_key, payload)
                    for file in path.glob("evidence.sqlite*")),
                "seeded passwords and order payload are absent from Foundry SQLite files")
    finally:
        admin_process("pg_ctl", "-D", str(data), "-m", "immediate", "-w", "stop")


if __name__ == "__main__":
    os.umask(0o077)
    check_network()
    with tempfile.TemporaryDirectory(prefix="pg-shadow-") as directory:
        run(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), Path(directory))

"""Shared helpers for review_durability harnesses (Linux bench host)."""
import os, pathlib, subprocess, sys, time, socket

_PORT_COUNTER = [0]
def free_port(base=22200):
    # Rotating allocation in 22200-22249 (round-2 task range):
    # successive calls in this process get distinct ports
    # (up-front multi-node allocation), and ports recycle after a
    # full cycle (long harnesses boot hundreds of servers
    # sequentially on the same range). PORT_OFF shifts the window
    # by whole ports for parallel harness processes.
    off = int(os.environ.get("PORT_OFF", "0"))
    lo = base + off
    n = 50
    for k in range(n):
        cand = lo + ((_PORT_COUNTER[0] + k) % n)
        try:
            # SO_REUSEADDR: match the server listener's own bind
            # semantics — without it, TIME_WAIT entries from hundreds
            # of short-lived recon servers exhaust the 50-port range
            # mid-run ("no free port") although the server could bind.
            s2 = socket.socket(); s2.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s2.bind(("127.0.0.1", cand)); s2.close()
        except OSError:
            continue
        _PORT_COUNTER[0] += k + 1
        return cand
    raise RuntimeError(f"no free port in {lo}-{lo + n - 1}")

def bin_path():
    b = os.environ.get("ESUYO_BIN")
    if b: return b
    roots = [os.environ.get("CARGO_TARGET_DIR", ""), str(pathlib.Path.home() / "bench/wt-review-durability/target")]
    for r in roots:
        if r:
            p = pathlib.Path(r) / "debug" / "esuyo-server"
            if p.exists(): return str(p)
            p = pathlib.Path(r) / "release" / "esuyo-server"
            if p.exists(): return str(p)
    raise SystemExit("esuyo-server binary not found; set ESUYO_BIN")

def start_server(data_dir, pg_port, extra_args=(), env_extra=None, logname="server.log", work=None, node_id="n1"):
    data_dir = pathlib.Path(data_dir)
    logpath = (pathlib.Path(work) / logname) if work else (data_dir.parent / logname)
    env = dict(os.environ)
    if env_extra: env.update(env_extra)
    args = [bin_path(), "--data-dir", str(data_dir), "--listen", f"127.0.0.1:{pg_port}",
            "--auth", "trust"] + (["--node-id", node_id] if node_id else []) + list(extra_args)
    lf = open(logpath, "ab")
    proc = subprocess.Popen(args, stdout=lf, stderr=lf, env=env,
                            start_new_session=True, close_fds=True)
    return proc, logpath

def wait_up(port, proc=None, timeout=25):
    import psycopg
    t0 = time.time(); last = None
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode} before listening")
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2",
                            autocommit=True).close()
            return time.time() - t0
        except Exception as e:
            last = e; time.sleep(0.15)
    raise RuntimeError(f"server on {port} not up in {timeout}s: {last}")

def conn(port):
    import psycopg
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo", autocommit=True)

LOCKFILE = None
def kill_proc(proc):
    if proc is None: return
    try:
        if proc.poll() is None:
            proc.kill()  # SIGKILL to process group leader (start_new_session)
            try: proc.wait(timeout=10)
            except Exception: pass
    except Exception:
        pass

def stop_proc(proc, timeout=15):
    if proc is None: return
    try:
        if proc.poll() is None:
            proc.terminate()
            try: proc.wait(timeout=timeout)
            except Exception:
                proc.kill()
                try: proc.wait(timeout=5)
                except Exception: pass
    except Exception:
        pass

def tail(path, n=2000):
    try: return pathlib.Path(path).read_text(errors="replace")[-n:]
    except Exception: return ""

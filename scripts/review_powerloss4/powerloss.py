#!/usr/bin/env python3
"""Simulated power-loss audit.

Run a workload once under the LD_PRELOAD flight recorder (shim.c), then
replay the op log at many crash points through a durability model:
file contents survive only up to their last fsync/fdatasync (plus a
random torn-sector prefix of later writes), directory entries survive
only up to the last fsync of the parent directory (plus a random subset
of later creates/renames/unlinks). Each reconstructed directory is then
booted with the real server (no shim) and checked against the client's
acknowledged-write model. See docs/review-durability.md.

Usage:
  cc -O2 -shared -fPIC -o shim.so shim.c -ldl
  ESUYO_BIN=.../esuyo-server python3 powerloss.py --shim ./shim.so --cuts 40
"""
import argparse, json, os, pathlib, random, shutil, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import common

FAIL = []
def fail(msg):
    FAIL.append(msg); print(f"FAIL: {msg}", flush=True)

# ---------------------------------------------------------------- model
class Model:
    def __init__(self, root):
        self.root = str(pathlib.Path(root).resolve())
        self.entries = {self.root: {}}        # dir -> name -> ('f',inode)|('d',path)
        self.durable_entries = {self.root: {}}
        self.pending = {self.root: []}        # dir -> entry events since dir fsync
        self.content = {}                     # inode -> bytearray (volatile)
        self.durable_content = {}             # inode -> bytes at last fsync
        self.ops_after_sync = {}              # inode -> [op,...] since last fsync
        self.fd_inode = {}; self.fd_pos = {}; self.fd_dir = {}
        # Open file descriptions (round-2 F2): durability is per
        # INODE, and dup()/F_DUPFD clones alias fds onto one shared
        # description (shared file offset). fd -> ofd id; ofd ->
        # inode / shared offset. The pre-F2 model kept only per-fd
        # maps and never learned dup aliases (the shim did not log
        # them), so an fdatasync on a cloned WAL sync fd silently
        # failed to persist writes made through the original fd.
        self.fd_ofd = {}; self.ofd_inode = {}; self.ofd_pos = {}
        self.next_inode = 1; self.next_ofd = 1

    def _new_inode(self):
        i = self.next_inode; self.next_inode += 1
        self.content[i] = bytearray(); self.ops_after_sync[i] = []
        return i

    def _split(self, path):
        p = pathlib.PurePosixPath(path)
        parent = str(p.parent)
        return parent, p.name

    def _set_entry(self, dirpath, name, val):
        self.entries.setdefault(dirpath, {})[name] = val
        self.pending.setdefault(dirpath, []).append(("set", name, val, None))

    def _del_entry(self, dirpath, name):
        if name in self.entries.get(dirpath, {}):
            del self.entries[dirpath][name]
        self.pending.setdefault(dirpath, []).append(("del", name, None, None))

    def _inode_for_path(self, path):
        parent, name = self._split(path)
        v = self.entries.get(parent, {}).get(name)
        return v[1] if v and v[0] == 'f' else None

    def _new_ofd(self, inode, pos=0):
        o = self.next_ofd; self.next_ofd += 1
        self.ofd_inode[o] = inode; self.ofd_pos[o] = pos
        return o

    def _bind_fd(self, fd, inode, pos=0, ofd=None):
        if ofd is None: ofd = self._new_ofd(inode, pos)
        self.fd_ofd[fd] = ofd; self.fd_inode[fd] = inode
        self.fd_pos[fd] = self.ofd_pos.get(ofd, pos)
        return ofd

    def _resolve_inode(self, op):
        """Inode for an op: via the fd's open file description
        first, then by PATH (aliases: dup clones, reopen, rename).
        The trace records the path on every op, and paths name
        inodes directly, so path resolution also heals aliases the
        log never spelled out."""
        fd = op["fd"]; path = op["path"]
        ofd = self.fd_ofd.get(fd)
        if ofd is not None:
            inode = self.ofd_inode.get(ofd)
            if inode is not None: return inode
        inode = self.fd_inode.get(fd)
        if inode is not None: return inode
        if path and path != "-":
            return self._inode_for_path(path)
        return None

    def _resolve_ofd(self, op):
        """Open file description for an op, creating one (pos 0,
        or the fd's last known pos) when the fd was never opened
        or dup-logged in the trace."""
        fd = op["fd"]
        ofd = self.fd_ofd.get(fd)
        if ofd is not None: return ofd
        inode = self._resolve_inode(op)
        if inode is None: return None
        return self._bind_fd(fd, inode, self.fd_pos.get(fd, 0))

    def _apply_trunc(self, inode, n):
        c = self.content[inode]
        if n < len(c): del c[n:]
        elif n > len(c): c.extend(b"\x00" * (n - len(c)))
        self.ops_after_sync.setdefault(inode, []).append(("trunc", n))

    def replay(self, ops, upto, blobs):
        for idx in range(min(upto, len(ops))):
            op = ops[idx]
            if op["failed"]: continue
            kind = op["op"]; path = op["path"]; fd = op["fd"]
            try:
                if kind == "open":
                    pack = op["len"]; parent, name = self._split(path)
                    is_dir = parent not in self.entries and (path == self.root or True)
                    # Was this path a known dir? open of a dir for sync_dir:
                    existing = self.entries.get(parent, {}).get(name)
                    if path == self.root or (existing and existing[0] == 'd'):
                        if fd >= 0: self.fd_dir[fd] = path
                        continue
                    if existing and existing[0] == 'f':
                        inode = existing[1]
                    elif pack & 1:  # O_CREAT, new file
                        inode = self._new_inode()
                        self._set_entry(parent, name, ('f', inode))
                    else:
                        continue
                    if fd >= 0:
                        self._bind_fd(fd, inode, 0)
                    if pack & 2:  # O_TRUNC
                        self._apply_trunc(inode, 0)
                elif kind == "dup":
                    # fd = new fd, off = old fd, path = old fd's path.
                    # The clone shares the old fd's open file
                    # description (inode AND offset). When the old
                    # fd is unknown to the model, alias by path.
                    newfd = fd; oldfd = op["off"]
                    ofd = self.fd_ofd.get(oldfd)
                    if ofd is None:
                        inode = self._resolve_inode(op)
                        if inode is not None:
                            ofd = self._bind_fd(oldfd, inode,
                                                self.fd_pos.get(oldfd, 0))
                    if ofd is not None and newfd >= 0:
                        self.fd_ofd[newfd] = ofd
                        self.fd_inode[newfd] = self.ofd_inode[ofd]
                        self.fd_pos[newfd] = self.ofd_pos.get(ofd, 0)
                    if oldfd in self.fd_dir and newfd >= 0:
                        self.fd_dir[newfd] = self.fd_dir[oldfd]
                elif kind in ("write", "pwrite"):
                    inode = self._resolve_inode(op)
                    if inode is None: continue
                    data = blobs(op) if op["blob"] != "-" else b""
                    if len(data) != op["len"]:
                        data = data[:op["len"]]
                    ofd = self._resolve_ofd(op)
                    if kind == "pwrite":
                        pos = op["off"]
                    elif ofd is not None:
                        pos = self.ofd_pos.get(ofd, 0)
                    else:
                        pos = self.fd_pos.get(fd, 0)
                    if pos < 0: pos = 0
                    c = self.content.setdefault(inode, bytearray())
                    if pos > len(c): c.extend(b"\x00" * (pos - len(c)))
                    c[pos:pos+len(data)] = data
                    if kind == "write":
                        if ofd is not None: self.ofd_pos[ofd] = pos + len(data)
                        self.fd_pos[fd] = pos + len(data)
                    self.ops_after_sync.setdefault(inode, []).append(("write", pos, bytes(data)))
                elif kind == "writev_partial":
                    # Payload not recorded: model as unknown bytes (zeros).
                    inode = self._resolve_inode(op)
                    if inode is None: continue
                    ofd = self._resolve_ofd(op)
                    pos = self.ofd_pos.get(ofd, 0) if ofd is not None else self.fd_pos.get(fd, 0)
                    n = op["len"]
                    c = self.content[inode]
                    if pos + n > len(c): c.extend(b"\x00" * (pos + n - len(c)))
                    if ofd is not None: self.ofd_pos[ofd] = pos + n
                    self.fd_pos[fd] = pos + n
                    self.ops_after_sync.setdefault(inode, []).append(("write", pos, b"\x00" * n))
                elif kind == "seek":
                    ofd = self.fd_ofd.get(fd)
                    if ofd is not None: self.ofd_pos[ofd] = op["off"]
                    if fd in self.fd_pos or ofd is not None: self.fd_pos[fd] = op["off"]
                elif kind == "truncate":
                    inode = self._resolve_inode(op) if fd >= 0 else self._inode_for_path(path)
                    if inode is not None: self._apply_trunc(inode, op["len"])
                elif kind == "fallocate":
                    inode = self._resolve_inode(op)
                    if inode is None: continue
                    end = op["off"] + op["len"]
                    c = self.content[inode]
                    if end > len(c): c.extend(b"\x00" * (end - len(c)))
                    self.ops_after_sync.setdefault(inode, []).append(("write", op["off"], b"\x00" * op["len"]))
                elif kind == "rename":
                    sp, sn = self._split(path); dp, dn = self._split(op["path2"])
                    v = self.entries.get(sp, {}).pop(sn, None)
                    self.next_rid = getattr(self, 'next_rid', 0) + 1
                    rid = self.next_rid
                    self.pending.setdefault(sp, []).append(("del", sn, None, rid))
                    if v is not None:
                        self.entries.setdefault(dp, {})[dn] = v
                        self.pending.setdefault(dp, []).append(("set", dn, v, rid))
                elif kind == "link":
                    inode = self._inode_for_path(path)
                    if inode is not None:
                        dp, dn = self._split(op["path2"])
                        self._set_entry(dp, dn, ('f', inode))
                elif kind == "unlink":
                    parent, name = self._split(path); self._del_entry(parent, name)
                elif kind == "mkdir":
                    parent, name = self._split(path)
                    self.entries.setdefault(path, {})
                    self.durable_entries.setdefault(path, {})
                    self.pending.setdefault(path, [])
                    self._set_entry(parent, name, ('d', path))
                elif kind == "rmdir":
                    parent, name = self._split(path); self._del_entry(parent, name)
                    self.entries.pop(path, None)
                elif kind in ("syncfs", "sync"):
                    for inode in list(self.content.keys()):
                        self.durable_content[inode] = bytes(self.content[inode])
                        self.ops_after_sync[inode] = []
                    for d in list(self.entries.keys()):
                        self.durable_entries[d] = dict(self.entries.get(d, {}))
                        self.pending[d] = []
                elif kind in ("fsync", "fdatasync"):
                    # Directory sync: shim marks off=1, or the fd
                    # is a known dir fd. Everything else is a FILE
                    # sync resolved per-INODE (fd alias or path):
                    # data written through ANY fd of the same file
                    # becomes durable. (Round-2 F2.)
                    dirpath = self.fd_dir.get(fd) if op["off"] != 1 else path
                    if op["off"] == 1 or dirpath is not None or path in self.entries:
                        d = dirpath if dirpath is not None else path
                        self.durable_entries[d] = dict(self.entries.get(d, {}))
                        self.pending[d] = []
                    else:
                        inode = self._resolve_inode(op)
                        if inode is not None:
                            self.durable_content[inode] = bytes(self.content.get(inode, b""))
                            self.ops_after_sync[inode] = []
                elif kind == "close":
                    # Closing one dup alias leaves the shared open
                    # file description (and its offset) alive for
                    # the remaining fds.
                    self.fd_inode.pop(fd, None); self.fd_pos.pop(fd, None)
                    self.fd_dir.pop(fd, None); self.fd_ofd.pop(fd, None)
            except Exception:
                continue
        return self

    def reconstruct(self, outdir, rng):
        out = pathlib.Path(outdir)
        if out.exists(): shutil.rmtree(out)
        out.mkdir(parents=True)
        decisions = {}
        def final_entries(dirpath):
            cur = dict(self.durable_entries.get(dirpath, {}))
            for ev, name, val, rid in self.pending.get(dirpath, []):
                if rid is not None:
                    if rid not in decisions: decisions[rid] = rng.random() < 0.5
                    apply_ev = decisions[rid]
                else:
                    apply_ev = rng.random() < 0.5
                if apply_ev:
                    if ev == "set": cur[name] = val
                    else: cur.pop(name, None)
            return cur
        def torn_content(inode):
            ba = bytearray(self.durable_content.get(inode, b""))
            ops = list(self.ops_after_sync.get(inode, []))
            if getattr(self, "monotonic", False) and ops:
                # Realistic page-cache writeback: a single frontier
                # in op order per file. Ops before the frontier are
                # fully persisted, the frontier op is sector-torn,
                # later ops are absent. Length follows the frontier.
                if rng.random() < 0.5:
                    cut = len(ops)
                else:
                    cut = rng.randrange(len(ops) + 1)
                seq = list(ops[:cut])
                if cut < len(ops) and ops[cut][0] == "write":
                    _, pos, data = ops[cut]
                    k = rng.randrange(0, (len(data) // 512) + 1) * 512
                    if k:
                        seq.append(("write", pos, data[:k]))
                for rop in seq:
                    if rop[0] == "trunc":
                        n = rop[1]
                        if n < len(ba): del ba[n:]
                        elif n > len(ba): ba.extend(b"\x00" * (n - len(ba)))
                    else:
                        _, pos, data = rop
                        if pos > len(ba): ba.extend(b"\x00" * (pos - len(ba)))
                        ba[pos:pos+len(data)] = data
                return bytes(ba)
            for rop in ops:
                if rop[0] == "trunc":
                    if rng.random() < 0.5:
                        n = rop[1]
                        if n < len(ba): del ba[n:]
                        elif n > len(ba): ba.extend(b"\x00" * (n - len(ba)))
                else:
                    _, pos, data = rop
                    r = rng.random()
                    if r < 0.45: chunk = data
                    elif r < 0.8:
                        k = rng.randrange(0, (len(data) // 512) + 1) * 512
                        chunk = data[:min(k, len(data))]
                    else:
                        continue
                    if chunk:
                        if pos > len(ba): ba.extend(b"\x00" * (pos - len(ba)))
                        ba[pos:pos+len(chunk)] = chunk
            return bytes(ba)
        def walk(dirpath, rel):
            for name, val in final_entries(dirpath).items():
                if val[0] == 'd':
                    sub = out / rel / name; sub.mkdir(parents=True, exist_ok=True)
                    walk(val[1], rel / name)
                else:
                    p = out / rel / name
                    p.parent.mkdir(parents=True, exist_ok=True)
                    p.write_bytes(torn_content(val[1]))
        walk(self.root, pathlib.Path(""))
        return out

def load_ops(logpath, blobs_dir):
    ops = []
    for line in pathlib.Path(logpath).read_text(errors="replace").splitlines():
        f = line.split("\t")
        if len(f) < 10: continue
        try:
            ops.append(dict(seq=int(f[0]), ts=int(f[1]), op=f[2], path=f[3], path2=f[4],
                            fd=int(f[5]), off=int(f[6]), len=int(f[7]), blob=f[8],
                            failed=int(f[9]) == 1))
        except ValueError:
            continue
    cache = {}
    def blob(op):
        s = op["blob"]
        if s not in cache:
            p = pathlib.Path(blobs_dir) / s
            cache[s] = p.read_bytes() if p.exists() else b""
        return cache[s]
    return ops, blob

# ---------------------------------------------------------------- workload
N_INS, ROWS = 40, 10
def run_workload(work, shim):
    data = work / "data"; data.mkdir(parents=True, exist_ok=True)
    blobs = work / "blobs"; blobs.mkdir(exist_ok=True)
    log = work / "shim.tsv"; log.write_text("")
    port = common.free_port()
    env = {"SHIM_ROOT": str(data.resolve()), "SHIM_LOG": str(log.resolve()),
           "SHIM_BLOBS": str(blobs.resolve()), "LD_PRELOAD": str(pathlib.Path(shim).resolve())}
    proc, srvlog = common.start_server(data, port, ["--wal-segment-bytes", "1048576",
        "--wal-sync", "batch"], env_extra=env, work=work)
    acks = []
    def rec(name, key, fn):
        r = fn(); acks.append(dict(name=name, key=key, ts=time.time_ns())); return r
    try:
        common.wait_up(port, proc)
        import psycopg
        with common.conn(port) as c:
            cur = c.cursor()
            rec("create", "t", lambda: c.execute(
                "CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"))
            for s in range(N_INS):
                vals = ",".join(
                    f"({s*ROWS+i},'2026-12-11 10:00:{i:02d}','S{i%5}',{s*ROWS+i}.5)"
                    for i in range(ROWS))
                rec("insert", s, lambda v=vals: c.execute(f"INSERT INTO t VALUES {v}"))
            def do_copy():
                with cur.copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
                    for i in range(1000, 1020):
                        cp.write_row([i, "2026-12-12 10:00:00", "C", i + 0.5])
            rec("copy", 0, do_copy)
            rec("delete", 0, lambda: c.execute("DELETE FROM t WHERE id >= 0 AND id < 5"))
            rec("update", 0, lambda: c.execute("UPDATE t SET px = -1 WHERE id >= 10 AND id < 15"))
            rec("alter", 0, lambda: c.execute("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 7"))
            rec("create2", 0, lambda: c.execute("CREATE TABLE t2 (id LONG)"))
            rec("insert2", 0, lambda: c.execute("INSERT INTO t2 VALUES (1),(2),(3)"))
            rec("truncate2", 0, lambda: c.execute("TRUNCATE TABLE t2"))
            rec("insert2b", 0, lambda: c.execute("INSERT INTO t2 VALUES (9)"))
            rec("drop2", 0, lambda: c.execute("DROP TABLE t2"))
    finally:
        common.kill_proc(proc)
    (work / "acks.json").write_text(json.dumps(acks))
    return data, log, blobs, acks

def verify_recon(outdir, work, idx, crash_ts, acks, rng_note, grace_ns=25_000_000):
    port = common.free_port()
    proc, srvlog = common.start_server(outdir, port,
        ["--wal-segment-bytes", "1048576", "--wal-sync", "batch"],
        work=work, logname=f"recon{idx}.log")
    def acked(name, key=0):
        for a in acks:
            if a["name"] == name and a["key"] == key:
                return a["ts"] < crash_ts - grace_ns
        return False
    def maybe(name, key=0):
        for a in acks:
            if a["name"] == name and a["key"] == key:
                return not (a["ts"] < crash_ts - 2_000_000_000)  # acked or unknown-window
        return False
    try:
        try:
            common.wait_up(port, proc, timeout=20)
        except Exception as e:
            fail(f"cut {idx}: server did not start on reconstructed dir: {e}; log tail: {common.tail(srvlog)!r}")
            return
        import psycopg
        # second-restart idempotence is checked by caller via restart flag below
        with common.conn(port) as c:
            if not acked("create"):
                return  # crash before create ack: any state allowed
            try:
                ids = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
            except Exception as e:
                if acked("create"):
                    fail(f"cut {idx}: create acked but t unreadable: {e}")
                return
            idset = set(ids)
            if len(ids) != len(idset):
                fail(f"cut {idx}: duplicate ids after restart ({len(ids)} rows, {len(idset)} distinct)")
            for s in range(N_INS):
                want = set(range(s*ROWS, (s+1)*ROWS)); have = want & idset
                deleted = acked("delete") and s == 0
                if acked("insert", s) and not deleted and have != want:
                    fail(f"cut {idx}: acked insert stmt {s} lost/partial: have {sorted(have)} want {sorted(want)}")
                if have not in (set(), want) and not (s == 0 and acked("delete")):
                    # stmt0 may be partially deleted only if delete applied partially (must not happen)
                    fail(f"cut {idx}: insert stmt {s} partial: {sorted(have)}")
                if s == 0 and (acked("insert", 0) or acked("delete")):
                    d = {i for i in range(5)} & idset
                    if acked("delete") and d:
                        fail(f"cut {idx}: acked DELETE not applied, ids remain {sorted(d)}")
                    if not acked("delete") and acked("insert", 0) and d != set(range(5)):
                        fail(f"cut {idx}: unacked DELETE partially applied: remaining {sorted(d)}")
            # copy stmt
            want = set(range(1000, 1020)); have = want & idset
            if acked("copy") and have != want:
                fail(f"cut {idx}: acked COPY lost/partial: have {len(have)}/20")
            if have not in (set(), want):
                fail(f"cut {idx}: COPY partial (unacked must be all-or-none): {len(have)}/20")
            # update stmt
            if acked("update") and set(range(10,15)) <= idset:
                px = [r[0] for r in c.execute("SELECT px FROM t WHERE id>=10 AND id<15 ORDER BY id").fetchall()]
                if any(v != -1 for v in px):
                    fail(f"cut {idx}: acked UPDATE not fully applied px={px}")
            if not acked("update") and set(range(10,15)) <= idset and acked("insert", 1):
                px = [r[0] for r in c.execute("SELECT px FROM t WHERE id>=10 AND id<15 ORDER BY id").fetchall()]
                if 0 < sum(1 for v in px if v == -1) < len(px):
                    fail(f"cut {idx}: unacked UPDATE partially applied px={px}")
            # alter: probe SELECT extra (column either fully there or absent)
            has_extra = None
            try:
                vals = [r[0] for r in c.execute("SELECT extra FROM t LIMIT 100000").fetchall()]
                has_extra = True
                if acked("alter") and any(v != 7 for v in vals):
                    fail(f"cut {idx}: acked ALTER applied but extra values wrong: {vals[:10]}")
            except Exception:
                has_extra = False
            if acked("alter") and not has_extra:
                fail(f"cut {idx}: acked ALTER (ADD COLUMN) lost after restart")
            # drop t2
            if acked("drop2"):
                try:
                    c.execute("SELECT * FROM t2 LIMIT 1").fetchall()
                    fail(f"cut {idx}: acked DROP TABLE t2 lost (table still readable)")
                except Exception:
                    pass
            # sym index consistency: sym for insert id i is S(i%5 rel to stmt row i%10 -> S((i%10)%5)=S(i%5))
            rows = c.execute("SELECT id, sym FROM t").fetchall()
            bad = [(i, s) for i, s in rows if i < 1000 and s != f"S{i % 5}"]
            bad += [(i, s) for i, s in rows if i >= 1000 and s != "C"]
            if bad:
                fail(f"cut {idx}: sym column inconsistent with ids (first 5): {bad[:5]}")
        first_ids = list(ids)
        # clean stop + second restart idempotence (ids equal)
        common.stop_proc(proc); proc = None
        port2 = common.free_port()
        proc, srvlog2 = common.start_server(outdir, port2,
            ["--wal-segment-bytes", "1048576", "--wal-sync", "batch"],
            work=work, logname=f"recon{idx}b.log")
        common.wait_up(port2, proc, timeout=20)
        with common.conn(port2) as c:
            try:
                ids2 = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
            except Exception as e2:
                fail(f"cut {idx}: second restart unreadable: {e2}")
                ids2 = None
            if ids2 is not None and ids2 != first_ids:
                fail(f"cut {idx}: second restart not idempotent: {len(first_ids)} -> {len(ids2)} rows")
    except Exception as e:
        fail(f"cut {idx}: verification error: {type(e).__name__}: {e}")
    finally:
        common.stop_proc(proc)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shim", default="shim.so")
    ap.add_argument("--work", default="work-powerloss")
    ap.add_argument("--cuts", type=int, default=40)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--reuse-log", action="store_true", help="reuse existing shim.tsv/acks.json in work")
    ap.add_argument("--monotonic", action="store_true", help="monotonic writeback-frontier tearing instead of independent per-write tearing")
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    if work.exists() and not a.reuse_log:
        shutil.rmtree(work)
    work.mkdir(parents=True, exist_ok=True)
    if a.reuse_log:
        data = work / "data"; log = work / "shim.tsv"; blobs = work / "blobs"
        acks = json.loads((work / "acks.json").read_text())
    else:
        data, log, blobs, acks = run_workload(work, a.shim)
    ops, blobfn = load_ops(log, blobs)
    print(f"ops={len(ops)} acks={len(acks)}")
    if not ops:
        print("FAIL: shim recorded no ops (check LD_PRELOAD path / SHIM_ROOT)"); return 2
    rng = random.Random(a.seed)
    # crash points: evenly spaced + near each ack boundary
    points = set()
    for i in range(a.cuts):
        points.add(int(i * (len(ops) - 1) / max(1, a.cuts - 1)))
    for ack in acks:
        ts = ack["ts"]
        # last op before ack ts
        lo, hi = 0, len(ops)
        while lo < hi:
            mid = (lo + hi) // 2
            if ops[mid]["ts"] <= ts: lo = mid + 1
            else: hi = mid
        for d in (-3, -1, 0, 2):
            j = lo + d
            if 0 <= j < len(ops): points.add(j)
    points = sorted(points)
    print(f"crash points: {len(points)}")
    for idx, cp in enumerate(points):
        m = Model(data).replay(ops, cp, blobfn)
        m.monotonic = a.monotonic
        out = m.reconstruct(work / f"recon{idx}", rng)
        print(f"[{idx}] crash at op {cp}/{len(ops)} ts={ops[cp]['ts'] if cp < len(ops) else '-'} -> {out}", flush=True)
        verify_recon(out, work, idx, ops[cp]["ts"] if cp < len(ops) else 0, acks, "")
        shutil.rmtree(out, ignore_errors=True)
    print(f"\nFAILURES: {len(FAIL)}")
    for f in FAIL[:50]: print(" -", f)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())

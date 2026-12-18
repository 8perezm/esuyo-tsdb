import sys
base="/home/agent/bench/perf_constraints"
N=5_000_000
with open(base+"/copy5m.tsv","w") as f:
    ts="2020-01-01 00:00:00"
    chunk=[]
    for i in range(N):
        chunk.append(f"{ts}\t{i}\t{i%1000}\n")
        if len(chunk)>=100000:
            f.write("".join(chunk)); chunk.clear()
    f.write("".join(chunk))
with open(base+"/copy_tsid.tsv","w") as f:
    ts="2020-01-01 00:00:00"
    chunk=[]
    for i in range(N):
        chunk.append(f"{ts}\t{i}\n")
        if len(chunk)>=100000:
            f.write("".join(chunk)); chunk.clear()
    f.write("".join(chunk))
with open(base+"/inserts100k.sql","w") as f:
    chunk=[]
    for i in range(100_000):
        chunk.append(f"INSERT INTO ins_plain (ts, id, v) VALUES (\x272020-01-01 00:00:00\x27, {i}, {i%1000});\n")
        if len(chunk)>=10000:
            f.write("".join(chunk)); chunk.clear()
    f.write("".join(chunk))
print("done")

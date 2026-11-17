#!/usr/bin/env python3
"""Calibrate random_page_cost / effective_io_concurrency for one disk (run ON a
worker, as root, with PostgreSQL STOPPED). Reads existing PostgreSQL data files
read-only (nothing is written):

  sudo python3 calibrate_disk.py <segment files...>

1. sequential: buffered 8 kB read() over the files (kernel read-ahead on), as a
   PostgreSQL sequential scan reads -> MB/s and ms per 8 kB page;
2. random QD1: O_DIRECT 8 kB pread() at random page offsets, one at a time, as a
   PostgreSQL 16 index scan reads -> latency and MB/s;
   uncached random_page_cost = (ms per random page) / (ms per sequential page);
3. random QD-N: N threads doing O_DIRECT 8 kB random preads -> MB/s per N; the
   point where adding concurrency stops helping is the empirical
   effective_io_concurrency.
The OS page cache is dropped before every test.
"""
import mmap, os, random, statistics, subprocess, sys, threading, time

PAGE = 8192
files = sys.argv[1:]
sizes = [os.path.getsize(f) for f in files]
pages = [(f, s // PAGE) for f, s in zip(files, sizes)]
total_pages = sum(n for _, n in pages)


def drop_caches():
    subprocess.run("sync; echo 3 > /proc/sys/vm/drop_caches", shell=True, check=True)


def random_page():
    k = random.randrange(total_pages)
    for f, n in pages:
        if k < n:
            return f, k * PAGE
        k -= n


# 1. sequential (buffered, read-ahead), first 2 GiB
drop_caches()
limit = 2 << 30
done = 0
t0 = time.perf_counter()
for f in files:
    with open(f, "rb", buffering=0) as fh:
        while done < limit:
            b = fh.read(PAGE)
            if not b:
                break
            done += len(b)
    if done >= limit:
        break
dt = time.perf_counter() - t0
seq_ms = dt * 1000 / (done / PAGE)
print(f"sequential: {done / 2**20:.0f} MiB in {dt:.1f} s = {done / 2**20 / dt:.1f} MiB/s, "
      f"{seq_ms * 1000:.1f} us per 8 kB page")

# 2. random QD1, O_DIRECT
fds = {f: os.open(f, os.O_RDONLY | os.O_DIRECT) for f in files}
drop_caches()
buf = mmap.mmap(-1, PAGE)
lat = []
for _ in range(3000):
    f, off = random_page()
    t = time.perf_counter()
    os.preadv(fds[f], [buf], off)
    lat.append((time.perf_counter() - t) * 1000)
rnd_ms = statistics.mean(lat)
q = statistics.quantiles(lat, n=100)
print(f"random QD1: 3000 reads, mean {rnd_ms:.2f} ms, p50 {q[49]:.2f} ms, p99 {q[98]:.2f} ms, "
      f"{PAGE / 2**20 / (rnd_ms / 1000):.2f} MiB/s")
print(f"==> uncached random/sequential cost ratio = {rnd_ms / seq_ms:.1f}")

# 3. random QD-N
def worker(stop, counter):
    b = mmap.mmap(-1, PAGE)
    n = 0
    while not stop.is_set():
        f, off = random_page()
        os.preadv(fds[f], [b], off)
        n += 1
    counter.append(n)

print("random QD-N (O_DIRECT 8 kB, 12 s each):")
for qd in (1, 2, 4, 8, 16, 32, 64):
    drop_caches()
    stop, counter = threading.Event(), []
    ts = [threading.Thread(target=worker, args=(stop, counter)) for _ in range(qd)]
    t0 = time.perf_counter()
    for t in ts:
        t.start()
    time.sleep(12)
    stop.set()
    for t in ts:
        t.join()
    dt = time.perf_counter() - t0
    iops = sum(counter) / dt
    print(f"   QD {qd:3d}: {iops:8.0f} IOPS = {iops * PAGE / 2**20:7.2f} MiB/s")

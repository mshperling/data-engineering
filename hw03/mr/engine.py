"""Минимальный MapReduce-движок поверх S3 (RustFS).

Поток выполнения, как в Hadoop:
  1. split:   объект S3 делится на диапазоны байт (input splits) фиксированного размера;
  2. map:     каждая map-задача читает СВОЙ диапазон из S3 через Range GET потоком, чанками;
              запись принадлежит сплиту, если её первый байт лежит внутри диапазона
              (первую неполную строку пропускаем, последнюю дочитываем за границей);
  3. combine: (опционально) локальная свёртка выхода map до записи на диск;
  4. shuffle: выход map партиционируется crc32(key) % R и пишется в локальные spill-файлы;
  5. reduce:  reduce-задача r собирает партицию r со всех map и суммирует значения.
Отказоустойчивость: попытка задачи пишет в каталог _attempt-N и коммитится атомарным rename;
упавшая задача перезапускается (до MAX_ATTEMPTS), выход упавшей попытки отбрасывается.
"""
import json
import os
import shutil
import time
import zlib
from collections import Counter, defaultdict
from multiprocessing import Pool

MAX_ATTEMPTS = 3


def make_splits(size: int, split_size: int):
    return [(i, off, min(off + split_size, size)) for i, off in enumerate(range(0, size, split_size))]


def iter_split_lines(s3, bucket, key, start, end, size, chunk_size, counters):
    """Строки, начинающиеся в [start, end). Читает S3 Range-запросом, порциями по chunk_size байт."""
    resp = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{size - 1}")
    body = resp["Body"]
    pos = start          # абсолютное смещение начала buf
    buf = b""
    skip_first = start != 0
    try:
        while True:
            chunk = body.read(chunk_size)
            if chunk:
                counters["s3_chunks"] += 1
                counters["s3_bytes"] += len(chunk)
            eof = not chunk
            buf += chunk
            while True:
                nl = buf.find(b"\n")
                if nl < 0:
                    break
                line, buf = buf[:nl], buf[nl + 1:]
                line_start = pos
                pos += nl + 1
                if skip_first:          # хвост записи из предыдущего сплита
                    skip_first = False
                    continue
                if line_start >= end:   # запись принадлежит следующему сплиту
                    return
                yield line
            if eof:
                if buf and not skip_first and pos < end:
                    yield buf
                return
    finally:
        body.close()


def _run_map_task(args):
    job, task, attempt = args
    import importlib
    jobmod = importlib.import_module(job["module"])
    from config import s3_client
    s3 = s3_client()
    tid, start, end = task
    out_dir = os.path.join(job["work"], f"map-{tid:04d}")
    att_dir = os.path.join(out_dir, f"_attempt-{attempt}")
    shutil.rmtree(att_dir, ignore_errors=True)
    os.makedirs(att_dir)
    counters = Counter()
    R = job["reducers"]
    t0 = time.time()
    lines = iter_split_lines(s3, job["bucket"], job["key"], start, end, job["size"],
                             job["chunk_size"], counters)
    fail_after = job.get("fail", {}).get(str(tid)) if attempt == 1 else None
    mapper = jobmod.make_mapper(job["params"], counters)
    parts = defaultdict(list)
    if job["combiner"]:
        acc = Counter()
        for n, line in enumerate(lines):
            if fail_after is not None and n >= fail_after:
                raise RuntimeError(f"injected failure in map task {tid} after {n} records")
            for k, v in mapper(line):
                acc[k] += v
        for k, v in acc.items():
            parts[zlib.crc32(k.encode()) % R].append((k, v))
    else:  # без комбайнера: каждая пара (k, 1) уходит в shuffle как есть
        for n, line in enumerate(lines):
            if fail_after is not None and n >= fail_after:
                raise RuntimeError(f"injected failure in map task {tid} after {n} records")
            for k, v in mapper(line):
                parts[zlib.crc32(k.encode()) % R].append((k, v))
    emitted = 0
    for r in range(R):
        rows = parts.get(r, [])
        emitted += len(rows)
        with open(os.path.join(att_dir, f"part-{r}.jsonl"), "w", encoding="utf-8") as f:
            for k, v in rows:
                f.write(json.dumps([k, v], ensure_ascii=False) + "\n")
    counters["map_output_records"] += emitted
    final = os.path.join(out_dir, "out")          # commit попытки
    shutil.rmtree(final, ignore_errors=True)
    os.rename(att_dir, final)
    return tid, attempt, dict(counters), time.time() - t0


def _run_reduce_task(args):
    job, r = args
    acc = Counter()
    for d in sorted(os.listdir(job["work"])):
        p = os.path.join(job["work"], d, "out", f"part-{r}.jsonl")
        if os.path.exists(p):
            with open(p, encoding="utf-8") as f:
                for line in f:
                    k, v = json.loads(line)
                    acc[k] += v
    return r, acc


def run_job(job, log=print):
    """job: dict(module, bucket, key, params, split_size, chunk_size, reducers, workers, combiner, work, fail)."""
    from config import s3_client
    s3 = s3_client()
    job["size"] = s3.head_object(Bucket=job["bucket"], Key=job["key"])["ContentLength"]
    splits = make_splits(job["size"], job["split_size"])
    shutil.rmtree(job["work"], ignore_errors=True)
    os.makedirs(job["work"])
    log(f"[job] s3://{job['bucket']}/{job['key']} size={job['size']} B, splits={len(splits)} "
        f"x {job['split_size'] // 2**20} MiB, chunk={job['chunk_size'] // 2**10} KiB, "
        f"reducers={job['reducers']}, workers={job['workers']}, combiner={job['combiner']}")
    totals = Counter()
    pending = [(s, 1) for s in splits]
    with Pool(job["workers"]) as pool:
        while pending:
            results = [(t, a, pool.apply_async(_run_map_task, ((job, t, a),))) for t, a in pending]
            pending = []
            for t, a, res in results:
                try:
                    tid, att, c, dt = res.get()
                    totals.update(c)
                    log(f"[map {tid:02d}] attempt {att} OK  {dt:5.1f}s  bytes={c['s3_bytes']} "
                        f"chunks={c['s3_chunks']} records={c.get('records', 0)} "
                        f"matched={c.get('matched', 0)} out={c['map_output_records']}")
                except Exception as e:
                    log(f"[map {t[0]:02d}] attempt {a} FAILED: {e}")
                    if a >= MAX_ATTEMPTS:
                        raise RuntimeError(f"map task {t[0]} failed {a} times") from e
                    pending.append((t, a + 1))
                    log(f"[map {t[0]:02d}] rescheduled as attempt {a + 1}")
        log(f"[shuffle] map output records: {totals['map_output_records']}")
        reduced = pool.map(_run_reduce_task, [(job, r) for r in range(job["reducers"])])
    out = Counter()
    for r, acc in reduced:
        log(f"[reduce {r}] keys={len(acc)}")
        out.update(acc)
    return out, totals

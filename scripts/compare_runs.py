import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition

ROOT = Path(__file__).resolve().parent.parent
TOPICS = {"analytics": "sensor-analytics", "alerts": "sensor-alerts"}
KEYS = {
    "analytics": ("sensor_id", "window_start"),
    "alerts": ("sensor_id", "alert_type", "ts"),
}
VOLATILE = {"processed_at", "run_id", "_kafka_ts", "_partition", "_offset"}
FLOAT_TOL = 1e-6


def parse_args():
    p = argparse.ArgumentParser(description="Dump Flink output topics per run and diff two runs")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--out", default=str(ROOT / "runs"))
    p.add_argument("--a", default="earliest", help="run_id of the first run")
    p.add_argument("--b", default="latest", help="run_id of the second run")
    p.add_argument("--max-examples", type=int, default=10)
    p.add_argument("--timeout-ms", type=int, default=5000)
    return p.parse_args()


def read_topic(bootstrap, topic, timeout_ms):
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                             consumer_timeout_ms=timeout_ms, group_id=None)
    parts = consumer.partitions_for_topic(topic) or set()
    tps = [TopicPartition(topic, p) for p in sorted(parts)]
    if not tps:
        consumer.close()
        return []
    consumer.assign(tps)
    consumer.seek_to_beginning(*tps)
    end = consumer.end_offsets(tps)
    remaining = {tp for tp in tps if end[tp] > 0}
    rows = []
    while remaining:
        batch = consumer.poll(timeout_ms=timeout_ms)
        if not batch:
            break
        for tp, msgs in batch.items():
            for m in msgs:
                try:
                    rec = json.loads(m.value)
                except (ValueError, TypeError):
                    continue
                rec["_kafka_ts"] = m.timestamp
                rec["_partition"] = m.partition
                rec["_offset"] = m.offset
                rows.append(rec)
            if consumer.position(tp) >= end[tp]:
                remaining.discard(tp)
    consumer.close()
    return rows


def iso(ms):
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def runtime(rows):
    stamps = [r["processed_at"] for r in rows if isinstance(r.get("processed_at"), (int, float))]
    if not stamps:
        return {"first_output": None, "last_output": None, "span_sec": None, "records_per_sec": None}
    first, last = min(stamps), max(stamps)
    span = (last - first) / 1000.0
    return {
        "first_output": iso(first),
        "last_output": iso(last),
        "span_sec": round(span, 3),
        "records_per_sec": round(len(stamps) / span, 1) if span > 0 else None,
    }


def key_of(kind, rec):
    return tuple(rec.get(k) for k in KEYS[kind])


def values_equal(x, y):
    if isinstance(x, (int, float)) and isinstance(y, (int, float)):
        return abs(x - y) <= FLOAT_TOL
    return x == y


def diff_fields(ra, rb):
    fields = (set(ra) | set(rb)) - VOLATILE
    return {f: [ra.get(f), rb.get(f)] for f in sorted(fields) if not values_equal(ra.get(f), rb.get(f))}


def index(kind, rows):
    idx = {}
    dupes = 0
    for r in rows:
        k = key_of(kind, r)
        if k in idx:
            dupes += 1
        idx[k] = r
    return idx, dupes


def compare(kind, rows_a, rows_b, max_examples):
    ia, dupes_a = index(kind, rows_a)
    ib, dupes_b = index(kind, rows_b)
    only_a = sorted(set(ia) - set(ib), key=str)
    only_b = sorted(set(ib) - set(ia), key=str)
    changed = []
    field_counter = Counter()
    for k in sorted(set(ia) & set(ib), key=str):
        d = diff_fields(ia[k], ib[k])
        if d:
            changed.append({"key": list(k), "diff": d})
            field_counter.update(d.keys())
    strip = lambda r: {k: v for k, v in r.items() if k not in VOLATILE}
    result = {
        "count_a": len(rows_a),
        "count_b": len(rows_b),
        "unique_keys_a": len(ia),
        "unique_keys_b": len(ib),
        "duplicate_keys_a": dupes_a,
        "duplicate_keys_b": dupes_b,
        "common": len(set(ia) & set(ib)),
        "only_in_a": len(only_a),
        "only_in_b": len(only_b),
        "changed": len(changed),
        "changed_fields": dict(field_counter.most_common()),
        "examples_only_in_a": [strip(ia[k]) for k in only_a[:max_examples]],
        "examples_only_in_b": [strip(ib[k]) for k in only_b[:max_examples]],
        "examples_changed": changed[:max_examples],
    }
    if kind == "alerts":
        result["by_type_a"] = dict(Counter(r.get("alert_type") for r in rows_a))
        result["by_type_b"] = dict(Counter(r.get("alert_type") for r in rows_b))
    if kind == "analytics":
        result["records_in_windows_a"] = sum(r.get("count", 0) for r in rows_a)
        result["records_in_windows_b"] = sum(r.get("count", 0) for r in rows_b)
    return result


def write_jsonl(path, rows):
    with open(path, "w", encoding="utf-8") as f:
        for r in sorted(rows, key=lambda r: (str(r.get("sensor_id")), r.get("window_start", r.get("ts", 0)))):
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def main():
    args = parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    by_run = defaultdict(lambda: defaultdict(list))
    for kind, topic in TOPICS.items():
        rows = read_topic(args.bootstrap, topic, args.timeout_ms)
        print(f"{topic}: {len(rows):,} records")
        for r in rows:
            by_run[r.get("run_id") or "unknown"][kind].append(r)

    summary = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "runs": {}}
    for run_id, kinds in sorted(by_run.items()):
        for kind in TOPICS:
            write_jsonl(out / f"{run_id}_{kind}.jsonl", kinds.get(kind, []))
        all_rows = kinds.get("analytics", []) + kinds.get("alerts", [])
        summary["runs"][run_id] = {
            "analytics": len(kinds.get("analytics", [])),
            "alerts": len(kinds.get("alerts", [])),
            "alert_types": dict(Counter(r.get("alert_type") for r in kinds.get("alerts", []))),
            "runtime": runtime(all_rows),
        }
    print(f"Runs found: {', '.join(sorted(by_run)) or 'none'} -> files in {out}")

    if args.a in by_run and args.b in by_run:
        report = {"a": args.a, "b": args.b}
        for kind in TOPICS:
            report[kind] = compare(kind, by_run[args.a].get(kind, []), by_run[args.b].get(kind, []), args.max_examples)
        report["runtime_a"] = summary["runs"][args.a]["runtime"]
        report["runtime_b"] = summary["runs"][args.b]["runtime"]
        summary["comparison"] = report
        print_report(report)
    else:
        missing = [r for r in (args.a, args.b) if r not in by_run]
        print(f"Skipping diff, no output for run(s): {', '.join(missing)}")

    with open(out / "summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    print(f"Summary: {out / 'summary.json'}")
    return 0


def print_report(rep):
    a, b = rep["a"], rep["b"]
    print()
    print(f"{'':28}{a:>14}{b:>14}")
    for kind in TOPICS:
        r = rep[kind]
        print(f"{kind + ' records':28}{r['count_a']:>14,}{r['count_b']:>14,}")
        print(f"{kind + ' unique keys':28}{r['unique_keys_a']:>14,}{r['unique_keys_b']:>14,}")
    ra, rb = rep["analytics"], rep["alerts"]
    print(f"{'readings in windows':28}{ra['records_in_windows_a']:>14,}{ra['records_in_windows_b']:>14,}")
    for t in sorted(set(rb["by_type_a"]) | set(rb["by_type_b"])):
        print(f"{'  ' + t:28}{rb['by_type_a'].get(t, 0):>14,}{rb['by_type_b'].get(t, 0):>14,}")
    span_a = rep["runtime_a"]["span_sec"]
    span_b = rep["runtime_b"]["span_sec"]
    print(f"{'output span (s)':28}{span_a if span_a is not None else '-':>14}{span_b if span_b is not None else '-':>14}")
    print()
    for kind in TOPICS:
        r = rep[kind]
        print(f"{kind}: common={r['common']:,} only_in_{a}={r['only_in_a']:,} only_in_{b}={r['only_in_b']:,} "
              f"changed={r['changed']:,} fields={r['changed_fields']}")


if __name__ == "__main__":
    sys.exit(main())

"""
ssis2dag — convert an SSIS .dtsx package into an Airflow DAG + SQL files.

Usage:
    python convert.py path\\to\\package.dtsx
    python convert.py path\\to\\folder\\ --out output
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from parser.dtsx_parser import parse
from emitters.dag_emitter import emit


def convert_one(src: Path, out: Path) -> dict:
    pkg = parse(src)
    rep = emit(pkg, out)
    rep["package"] = pkg.name
    rep["source"] = str(src)
    return rep


def main() -> int:
    ap = argparse.ArgumentParser(description="SSIS .dtsx -> Airflow DAG + SQL")
    ap.add_argument("source", help=".dtsx file or folder containing them")
    ap.add_argument("--out", default="output", help="output directory")
    args = ap.parse_args()

    src = Path(args.source)
    out = Path(args.out)
    files = sorted(src.glob("*.dtsx")) if src.is_dir() else [src]

    if not files:
        print(f"No .dtsx files found in {src}")
        return 1

    reports = []
    for f in files:
        try:
            rep = convert_one(f, out)
            reports.append(rep)
            n_ok = len(rep["supported"])
            n_stub = len(rep["stubbed"])
            total = n_ok + n_stub
            pct = (100 * n_ok / total) if total else 0
            print(f"[OK]   {f.name:40} {n_ok}/{total} tasks converted ({pct:.0f}%)")
            for s in rep["stubbed"]:
                print(f"       ! stubbed: {s['task']} ({s['kind']})")
        except Exception as e:
            print(f"[FAIL] {f.name:40} {type(e).__name__}: {e}")
            reports.append({"source": str(f), "error": str(e)})

    out.mkdir(parents=True, exist_ok=True)
    rp = out / "conversion_report.json"
    rp.write_text(json.dumps(reports, indent=2), encoding="utf-8")

    print(f"\nDAGs  -> {out / 'dags'}")
    print(f"SQL   -> {out / 'sql'}")
    print(f"Report-> {rp}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

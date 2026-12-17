"""Ejecuta el flujo completo de generación, INDEXPACK() y benchmark real en DATA_DIR."""

from __future__ import annotations

import argparse
import json

from core.benchmark import run_benchmark_suite
from core.config import get_settings
from core.indexpack import run_indexpack
from core.metadata import get_repo_summary
from scripts.generate_data import generate_dataset


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark real LSDFMS")
    parser.add_argument("--data-dir", type=str, default="./data")
    parser.add_argument("--num-files", type=int, default=3000)
    parser.add_argument("--students", type=int, default=30000)
    parser.add_argument("--debts-per-student", type=int, default=3)
    parser.add_argument("--cancelled-ratio", type=float, default=0.35)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    settings = get_settings(args.data_dir)

    print("=== 1. Generando repositorio en DATA_DIR ===")
    gen = generate_dataset(
        settings=settings,
        num_files=args.num_files,
        num_students=args.students,
        debts_per_student=args.debts_per_student,
        cancelled_ratio=args.cancelled_ratio,
        seed=args.seed,
        clean=True,
    )
    before = get_repo_summary(settings)
    print("BEFORE INDEXPACK:", json.dumps(before, indent=2))

    print("=== 2. Ejecutando INDEXPACK() en repositorio activo ===")
    ip_res = run_indexpack(settings)
    after = get_repo_summary(settings)
    print("INDEXPACK RESULT:", json.dumps(ip_res, indent=2))
    print("AFTER INDEXPACK:", json.dumps(after, indent=2))

    print("=== 3. Ejecutando Benchmark (3 repeticiones) ===", flush=True)
    bench = run_benchmark_suite(
        settings=settings,
        num_files=args.num_files,
        num_students=args.students,
        debts_per_student=args.debts_per_student,
        cancelled_ratio=args.cancelled_ratio,
        repeats=args.repeats,
        seed=args.seed,
        verbose=True,
    )
    print("BENCHMARK SUMMARY:")
    print(json.dumps({k: v for k, v in bench.items() if k != "raw_trials"}, indent=2))


if __name__ == "__main__":
    main()

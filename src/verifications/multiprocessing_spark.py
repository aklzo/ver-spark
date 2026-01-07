from __future__ import annotations

import argparse
import multiprocessing as mp
import os
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class IterationInput:
    index: int
    sleep_seconds: float
    master: str


@dataclass(frozen=True)
class IterationResult:
    index: int
    pid: int
    app_id: str | None
    count: int | None
    error: str | None
    elapsed_seconds: float


def _run_iteration(payload: IterationInput) -> IterationResult:
    start = time.perf_counter()
    pid = os.getpid()
    app_id: str | None = None
    count: int | None = None
    error: str | None = None

    time.sleep(payload.sleep_seconds)

    try:
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.appName(f"ver-spark-iter-{payload.index}")
            .master(payload.master)
            .getOrCreate()
        )
        app_id = spark.sparkContext.applicationId
        count = spark.range(0, 100_000).where("id % 2 = 0").count()
        spark.stop()
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"

    elapsed = time.perf_counter() - start
    return IterationResult(
        index=payload.index,
        pid=pid,
        app_id=app_id,
        count=count,
        error=error,
        elapsed_seconds=elapsed,
    )


def run_parallel(
    *,
    iterations: int,
    workers: int,
    sleep_seconds: float,
    master: str,
    start_method: str,
) -> list[IterationResult]:
    ctx = mp.get_context(start_method)
    payloads = [
        IterationInput(index=i, sleep_seconds=sleep_seconds, master=master)
        for i in range(iterations)
    ]
    with ctx.Pool(processes=workers) as pool:
        return pool.map(_run_iteration, payloads)


def run_serial(
    *,
    iterations: int,
    sleep_seconds: float,
    master: str,
) -> list[IterationResult]:
    return [
        _run_iteration(
            IterationInput(index=i, sleep_seconds=sleep_seconds, master=master)
        )
        for i in range(iterations)
    ]


def format_results(results: list[IterationResult]) -> str:
    lines = []
    for result in results:
        status = "ok" if result.error is None else "error"
        lines.append(
            " | ".join(
                [
                    f"iter={result.index}",
                    f"pid={result.pid}",
                    f"status={status}",
                    f"app_id={result.app_id}",
                    f"count={result.count}",
                    f"elapsed={result.elapsed_seconds:.2f}s",
                    f"error={result.error}",
                ]
            )
        )
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run SparkSession creation inside multiprocessing workers to observe behavior."
        )
    )
    parser.add_argument("--iterations", type=int, default=4)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--sleep-seconds", type=float, default=0.2)
    parser.add_argument("--master", type=str, default="local[1]")
    parser.add_argument("--start-method", type=str, default="spawn")
    parser.add_argument("--mode", choices=["parallel", "serial"], default="parallel")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    if args.mode == "parallel":
        results = run_parallel(
            iterations=args.iterations,
            workers=args.workers,
            sleep_seconds=args.sleep_seconds,
            master=args.master,
            start_method=args.start_method,
        )
    else:
        results = run_serial(
            iterations=args.iterations,
            sleep_seconds=args.sleep_seconds,
            master=args.master,
        )

    print(format_results(results))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

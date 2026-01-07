from __future__ import annotations

import argparse
import os
import time
from dataclasses import dataclass
from typing import Any

try:
    from pyspark.sql import SparkSession
except Exception:  # pragma: no cover - pyspark may be missing in some runtimes
    SparkSession = None  # type: ignore[assignment]


@dataclass(frozen=True)
class RunResult:
    iteration_id: str
    pid: int
    app_id: str | None
    count: int | None
    error: str | None
    elapsed_seconds: float


def _build_spark_session(app_name: str, master: str | None) -> "SparkSession":
    if SparkSession is None:
        raise RuntimeError("pyspark is not available in this environment")

    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def run_once(
    *,
    iteration_id: str,
    sleep_seconds: float = 0.0,
    spark_session: "SparkSession | None" = None,
    master: str | None = None,
) -> RunResult:
    start = time.perf_counter()
    pid = os.getpid()
    app_id: str | None = None
    count: int | None = None
    error: str | None = None
    created_session = False

    if sleep_seconds:
        time.sleep(sleep_seconds)

    try:
        if spark_session is None:
            spark_session = _build_spark_session(
                app_name=f"ver-spark-foreach-{iteration_id}",
                master=master,
            )
            created_session = True

        app_id = spark_session.sparkContext.applicationId
        count = spark_session.range(0, 100_000).where("id % 2 = 0").count()
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
    finally:
        if created_session and spark_session is not None:
            spark_session.stop()

    elapsed = time.perf_counter() - start
    return RunResult(
        iteration_id=iteration_id,
        pid=pid,
        app_id=app_id,
        count=count,
        error=error,
        elapsed_seconds=elapsed,
    )


def as_dict(result: RunResult) -> dict[str, Any]:
    return {
        "iteration_id": result.iteration_id,
        "pid": result.pid,
        "app_id": result.app_id,
        "count": result.count,
        "error": result.error,
        "elapsed_seconds": result.elapsed_seconds,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Entry point for Fabric Data Factory ForEach notebook execution."
        )
    )
    parser.add_argument("--iteration-id", required=True)
    parser.add_argument("--sleep-seconds", type=float, default=0.0)
    parser.add_argument("--master", type=str, default=None)
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    result = run_once(
        iteration_id=args.iteration_id,
        sleep_seconds=args.sleep_seconds,
        master=args.master,
    )

    print(as_dict(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

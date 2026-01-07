from __future__ import annotations

from verifications import multiprocessing_spark


def main() -> int:
    return multiprocessing_spark.main()


if __name__ == "__main__":
    raise SystemExit(main())

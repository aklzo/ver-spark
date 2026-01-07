# ver-spark

Spark 関連の検証用サンドボックスです。複数の検証を整理して実施できるように
構成しています。

## 構成

- `src/`: 検証コード
- `docs/experiments/`: 検証メモと結果

## 検証一覧

- for 文内で Spark セッションを multiprocessing で複数生成する検証:
  `docs/experiments/multiprocessing-spark.md`
- Fabric Data Factory ForEach + Notebook 実行の検証:
  `docs/experiments/fabric-foreach-notebook.md`

## 使い方

```bash
uv run python src/main.py
```

# Fabric Data Factory ForEach + Notebook 実行の検証

## 目的

Spark セッションを VM 内で multiprocessing で複数起動するのではなく、
Data Factory Pipeline の ForEach で Notebook を並列実行する構成が妥当かを
確認するための簡易検証を行う。

## 前提

- 各 Notebook 実行は別プロセス/別ドライバの Spark セッションになる想定。
- Notebook 内では `spark` が既に存在する（Fabric の標準挙動）。

## Notebook に記載すべきエントリ

以下のスクリプトが Notebook から呼び出すエントリポイントです。

- `src/fabric/foreach_notebook_entry.py`

Notebook には次のように記述し、ForEach から渡されたパラメータで呼び出す。

```python
import sys
from pathlib import Path

# Notebook から src を import できるようにする
repo_root = Path("/mnt/workspace/ver-spark")
sys.path.append(str(repo_root / "src"))

from fabric.foreach_notebook_entry import run_once, as_dict

# 例: ForEach から渡される iteration_id を取得
iteration_id = str(mssparkutils.env.get("iteration_id", "0"))

result = run_once(iteration_id=iteration_id, spark_session=spark)
print(as_dict(result))
```

## Fabric UI での Pipeline 設定手順（ForEach + Notebook）

UI の呼称は更新される可能性があるため、概念ベースで記載する。

1. Fabric の Workspace で Data Factory を開き、新規 Pipeline を作成する。
2. Pipeline に `ForEach` アクティビティを追加する。
3. `ForEach` の items に配列を指定する。
   - 例: `@range(0, 5)` を設定すると 0〜4 が並列実行される。
4. `ForEach` の並列実行数（Batch count / Parallelism）を設定する。
5. `ForEach` の内側に `Notebook` アクティビティを配置する。
6. Notebook アクティビティの Notebook を対象ノートブックに指定する。
7. Notebook アクティビティのパラメータに `iteration_id` を追加する。
   - 例: `@string(item())` を `iteration_id` に割り当てる。
8. 保存して Pipeline を実行する。

Notebook 側では `iteration_id` の値が ForEach の item と一致する想定。

## ローカル実行（任意）

Fabric 以外で挙動を確認したい場合は以下を実行する。

```bash
uv run python src/fabric/foreach_notebook_entry.py --iteration-id 0
```

## 観察ポイント

- 各 Notebook 実行で別アプリ ID になるか。
- ForEach の並列数を増やした時の起動時間/安定性。
- エラー発生時の内容（ポート競合や Py4J エラーの有無）。

## 実行結果ログ

- 日付:
- 実行環境:
- パラメータ:
- 結果:
- エラー/警告:
- メモ:

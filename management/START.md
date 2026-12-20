# Personal Manager Agent 連携開始手順

基準: v0.5.2 独立受入（2026-12-20）、commit ace1fdabeddc880aa8ab59bad387f563a5c850cbfef2de26463b5e08dfb04139。
113件中PASS 110、FAIL 0、BLOCKED 3。対話試行は条件付きGO、正式定期通知は受信側の追加検証が必要。
この版は当時ローカルコミットで、GitHub mainはv0.5.1だった。ao3の実際の専用チェックアウトを用いる。
このZIPには管理Agent本体を同梱しない。以前の試行手順 pilot.md を優先する。

## 1. 配置と初期確認
プロジェクトルートで以下を実行。管理側の場所を実パスへ置換する。
```sh
python3 scripts/check_project.py
git init
git add .
git diff --cached --stat
git commit -m 'Initialize SHERLOCK Edge Phase 0'
export EDGE_ROOT="$(pwd -P)"
export MANAGER_ROOT="/absolute/path/to/github_manager_v052"
export STATE="$HOME/.local/state/sherlock-edge-pilot"
umask 077
mkdir -p "$STATE"
chmod 700 "$STATE"
test "$(git -C "$MANAGER_ROOT" rev-parse HEAD)" = ace1fdabeddc880aa8ab59bad387f563a5c850cbfef2de26463b5e08dfb04139
```
最後の照合が不一致なら止める。既存DBは使わない。既に専用DBがある場合は新しい試行を作るか、既存台帳を確認のうえ継続する。既存台帳を上書きimportしない。

## 2. 初回入力を作成
`management/availability.example.json` を私有フォルダーにコピーし、本人の実際の空き枠・予備に編集する。記載日時は架空例であり、予定を確約しない。
```sh
cp -n "$EDGE_ROOT/management/availability.example.json" "$STATE/availability.json"
# エディタで availability.json を編集した後
python3 "$EDGE_ROOT/scripts/build_pilot_input.py" \
  --availability "$STATE/availability.json" --out "$STATE/phase0-input.json"
```
生成時に既存出力の上書きは拒否される。タスク4件と見積・依存・完了条件を確認する。

## 3. 管理Agentの初回試行
管理Agentルートから、専用DBを初回のみimport（既存DBなら止める）。
```sh
cd "$MANAGER_ROOT"
test ! -e "$STATE/manager.sqlite3" || { echo 'Existing DB: stop'; exit 1; }
python3 -m manager --db "$STATE/manager.sqlite3" import "$STATE/phase0-input.json"
python3 -m manager --db "$STATE/manager.sqlite3" status
python3 -m manager --db "$STATE/manager.sqlite3" plan
```
入力形式とCLIは確認したv0.5.1の公開mainのREADME・運用ガイドに基づく。v0.5.2受入報告は互換マーカー維持を記載しているが、このZIPと実版の結合試験はao3で実施する。
計画案は人が確認して承認。自動承認・勝手なrevision更新は禁止。

## 4. 5開発日の運用
- 始業: status、plan、上限見積、未配置、依存、予備枠を確認し、承認後に着手。
- 終業: 実働、証拠、満たした条件、残条件、訂正量を確認。日次のSQLite backupを保存。接続停止後のコピーまたはsqlite3 backup。私有フォルダー0700、DB/設定0600。
- 5開発日目: `python3 -m manager --db "$STATE/manager.sqlite3" --format markdown report` とCSV版を確認。既定7暦日なので試行が長ければ実際の期間に合わせて --days を調整。
- 週次は日曜20:00 JSTを暫定案。まず手動で報告下書きを生成し、ユーザーが確認・共有する。重大課題とPhase完了時も報告する。到達報告は完了条件の照合と承認を別扱いにする。
- cron/外部通知は開始しない。空行、破損行隔離、後続処理、元ID重複排除、report_withheld、出力障害、切り戻しを合成データで検証し承認してから導入する。

## 停止条件
予定外の台帳更新、完了根拠欠落、参照誤公開、DBエラー、ao3本番サービスへの影響があれば停止・保全。最後の確認済みバックアップを別ファイルに復元し integrity_check と status/history を確認する。公開可否は自由記述にも適用。

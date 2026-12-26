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
生成時に既存出力の上書きは拒否される。技術計画の入力には実際の有効な空き枠が1つ以上必要。タスク4件と見積・依存・完了条件を確認する。04の開始可能時刻は試行日程から自動設定しない。独立担当・作業枠と着手はオーナーが承認する。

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

既存の専用DBを継続する場合は、旧入力、確定計画、実績、試行記録、変更理由を保全する。改訂入力は最新の既存入力を基に技術04の条件を更新し、試行日程由来のreleaseを取り除く。既存のタスクID、当初の基準、承認済み枠、完了根拠を引き継ぐ。登録前にDBのバックアップを別ファイルへ復元し、当該コピーで現行revisionを指定して改訂入力を検証する。専用DBへは改訂入力の承認後に登録し、登録後も別ファイルへの復元と整合性、status・historyを照合する。新計画案の保存と確定を区別する。

## 4. 5開発日の運用
管理Agentの正式採用評価は [本体の技術独立受入](../docs/PHASE-0.md) と別扱いとし、Phase 1の実開発と並行して試行を継続する。始業・終業の対話と当日の実績・根拠を確認して、実際に成立した開発日を数える。始業・終業の対話と実際の開発・管理作業の根拠を確認できない日は算入せず、足りない日数は必要な実作業のある後日の承認枠へ繰り越す。本人の実働分数を申告していない場合は不明と記録する。予定枠やAgent単独の作業を試行日とみなさない。開始済みの試行記録、未達、当初計画と変更理由を保持し、不明な本人実働や過去の証拠は推定で補わない。終業時バックアップの成否は運用品質として記録し、日数の成立判定とは区別する。5日分の実績が揃った後にオーナーが採否を判断する。

- 始業: status、plan、上限見積、未配置、依存、予備枠を確認し、承認後に着手。
- 終業: 本人の開発実働と管理実働、証拠、満たした条件、残条件、訂正量、計画との差分、負担が軽減された作業を確認。日次のSQLite backupを保存。接続停止後のコピーまたはsqlite3 backup。私有フォルダー0700、DB/設定0600。
- 5開発日目: `python3 -m manager --db "$STATE/manager.sqlite3" --format markdown report` とCSV版を確認。既定7暦日なので試行が長ければ実際の期間に合わせて --days を調整。
- 週次は日曜20:00 JSTを暫定案。まず手動で報告下書きを生成し、ユーザーが確認・共有する。重大課題とPhase完了時も報告する。到達報告は完了条件の照合と承認を別扱いにする。
- cron/外部通知は開始しない。空行、破損行隔離、後続処理、元ID重複排除、report_withheld、出力障害、切り戻しを合成データで検証し承認してから導入する。

## 停止条件
予定外の台帳更新、完了根拠欠落、参照誤公開、DBエラー、ao3本番サービスへの影響があれば停止・保全。最後の確認済みバックアップを別ファイルに復元し integrity_check と status/history を確認する。公開可否は自由記述にも適用。

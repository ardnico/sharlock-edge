# SHERLOCK Edge — Phase 0 starter

個人のLinux環境を観測し、異常の根拠を収集・説明するローカルAI基盤。
最初の用途はLinux障害調査。将来Wasmプラグイン、Jetson、外部センサーへ拡張する。
Phase 1の実装と合成試験を含む。技術方針と終了条件は[工程表](ROADMAP.md)を参照。

## 開発環境での開始
1. ZIPを既存リポジトリとは別のディレクトリに展開する。既存ファイルを上書きしない。
2. Python 3.11以上でプロジェクト専用venvを作る。システムの既定Pythonは切り替えず、venvの実行ファイルを直接使う。標準ライブラリのみ。

   ```sh
   python3.11 -m venv .venv
   .venv/bin/python -B scripts/check_project.py
   ```
3. git init、内容をレビューして初回コミットする。公開リポジトリへのpushは別途判断する。
4. [Phase 0の定義](docs/PHASE-0.md) に従って技術計画を準備する。管理Agentの [手動試行](management/START.md) は別の評価として扱い、Phase 1の実開発と並行して5開発日分の実績を記録する。

既に管理Agentがある場合も、その既存DB・設定やcronには手を加えない。
配置先・担当・実働枠は実際の開発環境で決める。秘密情報・勤務先の資料等をこのリポジトリに入れない。

## 読む順序
- AGENTS.md: 開発・検証・承認ルール
- ROADMAP.md: 全工程と機材ゲート
- docs/PHASE-0.md: 初期タスク、設計判断、受入条件
- management/START.md: Personal Manager Agentでの試行手順
- management/PROMPTS.md: 開発・独立検証・管理Agent用の指示
- management/phase0-tasks.json: 初期タスク4件（投入前に空き枠を指定）

保存の構成と既存DBを移行する場合の手順は [SQLiteの運用](docs/STORAGE-OPERATIONS.md) を参照。

# EDGE-P0-03 試験ケース一覧

60件の入力と期待値。状態は実装後の動作試験について示す。

| ID | 分類 | ケース | 入力と期待値 | 動作試験 |
|---|---|---|---|---|
| OB-01 | 正常 | CPU差分・guestの二重計上防止 | [observations.json](observations.json) | 未実施 |
| OB-02 | 境界 | CPU初回の基準化 | [observations.json](observations.json) | 未実施 |
| OB-03 | 異常 | CPUのiowait後退 | [observations.json](observations.json) | 未実施 |
| OB-04 | 境界 | CPU差分ゼロとCPU集合変更 | [observations.json](observations.json) | 未実施 |
| OB-05 | 正常 | メモリのバイト換算 | [observations.json](observations.json) | 未実施 |
| OB-06 | 異常 | メモリ必須項目なし | [observations.json](observations.json) | 未実施 |
| OB-07 | 境界 | メモリ範囲外またはオーバーフロー | [observations.json](observations.json) | 未実施 |
| OB-08 | 正常 | systemdの正常、異常、未ロード | [observations.json](observations.json) | 未実施 |
| OB-09 | 異常 | systemdプロパティ取得失敗 | [observations.json](observations.json) | 未実施 |
| TM-01 | 境界 | 鮮度境界の内外 | [observations.json](observations.json) | 未実施 |
| TM-02 | 異常 | 欠測を挟む変化と片側不明 | [observations.json](observations.json) | 未実施 |
| TM-03 | 異常 | 壁時計逆転と別ブート | [observations.json](observations.json) | 未実施 |
| TM-04 | 境界 | 再送、復帰後の再発、異内容の同一キー | [observations.json](observations.json) | 未実施 |
| TM-05 | 異常 | 観測のない根拠は回答保留 | [observations.json](observations.json) | 未実施 |
| TM-06 | 境界 | 独立稼働状態の有効期限と不在 | [observations.json](observations.json) | 未実施 |
| TM-07 | 境界 | 観測なしの回復イベントを再照合 | [observations.json](observations.json) | 未実施 |
| SC-01 | 正常 | 30秒周期と1+6+1+2秒の予算 | [schedule.json](schedule.json) | 未実施 |
| SC-02 | 異常 | 16対象の連続タイムアウトと8周期の公平性 | [schedule.json](schedule.json) | 未実施 |
| SC-03 | 境界 | 外部読取りを開始できない対象を繰り越す | [schedule.json](schedule.json) | 未実施 |
| SC-04 | 境界 | 上限ちょうどの出力と逐次打切り | [schedule.json](schedule.json) | 未実施 |
| SC-05 | 異常 | 前周期のOS滞留後に追い掛け実行しない | [schedule.json](schedule.json) | 未実施 |
| SC-06 | 異常 | 子の回収期限超過 | [schedule.json](schedule.json) | 未実施 |
| SC-07 | 境界 | 上限を超える17対象は設定拒否 | [schedule.json](schedule.json) | 未実施 |
| SC-08 | 正常 | 前半にCPUとメモリ、journalも同じ外部枠 | [schedule.json](schedule.json) | 未実施 |
| JR-01 | 正常 | 別表現のカーソルでもライブラリが同一行と判定 | [journal.json](journal.json) | 未実施 |
| JR-02 | 異常 | カーソル消失と末尾再基準化 | [journal.json](journal.json) | 未実施 |
| JR-03 | 異常 | 負値は取得失敗であり消失とは別 | [journal.json](journal.json) | 未実施 |
| JR-04 | 境界 | 32件の上限と33件目の次回読取り | [journal.json](journal.json) | 未実施 |
| JR-05 | 境界 | 64 KiBの途中行を除外 | [journal.json](journal.json) | 未実施 |
| JR-06 | 異常 | 同じバッチ再送と旧チェックポイント | [journal.json](journal.json) | 未実施 |
| JR-07 | 境界 | 新しい起動または復元世代で既定は遡及なし | [journal.json](journal.json) | 未実施 |
| JR-08 | 異常 | 実行中に入力が途絶し新基準が空 | [journal.json](journal.json) | 未実施 |
| JR-09 | 境界 | 初回15分境界と許可ユニットフィルター | [journal.json](journal.json) | 未実施 |
| JR-10 | 境界 | 進まない行と正常な空バッチを区別 | [journal.json](journal.json) | 未実施 |
| DB-01 | 正常 | 対象別の確定状態と観測を同時保存 | [storage.json](storage.json) | 未実施 |
| DB-02 | 異常 | 二対象の一方だけ確定後に容量不足と再起動 | [storage.json](storage.json) | 未実施 |
| DB-03 | 異常 | SQLite競合の上限と同周期再試行 | [storage.json](storage.json) | 未実施 |
| DB-04 | 異常 | I/O障害で確定結果不明、再照合で同じ入力あり | [storage.json](storage.json) | 未実施 |
| DB-05 | 境界 | 確定結果不明で未登録、または競合 | [storage.json](storage.json) | 未実施 |
| DB-06 | 異常 | 異常終了直前と直後の整合性 | [storage.json](storage.json) | 未実施 |
| DB-07 | 正常 | 別ファイル復元と履歴不連続 | [storage.json](storage.json) | 未実施 |
| DB-08 | 境界 | 容量の境界と補助余裕 | [storage.json](storage.json) | 未実施 |
| DB-09 | 境界 | CLIの期限と読取り接続の解放 | [storage.json](storage.json) | 未実施 |
| DB-10 | 異常 | 回復できないスキーマ・ジャーナル | [storage.json](storage.json) | 未実施 |
| DB-11 | 異常 | 復元候補の確定点またはカーソルが不一致 | [storage.json](storage.json) | 未実施 |
| DB-12 | 境界 | 7日の保持と確定点の保全 | [storage.json](storage.json) | 未実施 |
| ACL-01 | 正常 | 非特権から許可対象を読み取る | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| ACL-02 | 異常 | 空対象・不正名・許可外対象の拒否 | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| ACL-03 | 異常 | 不明版・余剰フィールド・不明操作を拒否 | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| ACL-04 | 異常 | CLIは別権限・read-onlyでDBを参照 | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| ACL-05 | 異常 | 入力のシステムjournal権限を限定できない | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| ACL-06 | 異常 | 分析停止時も事実表示と観測継続 | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| ACL-07 | 正常 | 版付き要求と応答の整合、許可キー | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| PF-01 | 境界 | CPU基準とRSSの境界ちょうど | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| PF-02 | 境界 | 限度超過は丸め込みせずFAIL | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| PF-03 | 境界 | p95と最大、遅延分母の区別 | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| PF-04 | 境界 | 計画分母と試行分母の違い | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| PF-05 | 異常 | 未計測と短命な子の採取漏れ | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| PF-06 | 正常 | 観測・取込・SQLite待ちで採否判断 | [policy-and-performance.json](policy-and-performance.json) | 未実施 |
| PF-07 | 正常 | 固定DBと障害注入の測定計画 | [policy-and-performance.json](policy-and-performance.json) | 未実施 |

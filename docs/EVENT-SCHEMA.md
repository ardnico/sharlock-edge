# EDGE-P0-03　イベント仕様 v1

この仕様は [基本設計](ARCHITECTURE.md) と [Phase 0の完了条件](PHASE-0.md) に沿った設計契約。対象はPhase 1の初期増分と後半の限定journal。JSONは受渡し時の論理形式を示す。SQLiteの列配置は実装時に決める。適合の確認は [試験計画](TEST-PLAN.md) に従う。

## 1. 記録の種類

| 種類 | 意味 | 確定の条件 |
|---|---|---|
| 観測 `observation` | 入力元を読み取った事実、または取得失敗・未実行の事実 | 取得結果と対象を検証し、観測とその対象の確定点を同時に保存 |
| イベント `event` | 規則が観測から導出した状態遷移、欠測、不連続、運用上の記録 | 対応する観測や確定点を参照でき、単一のトランザクションで確定 |
| 調査上の推定 `inference` | 根拠付きの仮説または回答保留 | 調査側の別領域に記録する。観測・イベントの更新権限は持たない |
| 稼働状態 `runtime_status` | 現在の収集プロセスと保存経路の状態を示す短命な要約 | DBのコミットとは独立。CLIは有効期限と信頼できる読取経路を確認して表示 |

事実を引用するときは元の観測のIDと世代を付ける。推定には支持・反証資料と次に必要な観測を添える。参照先を確認できない場合は回答を保留する。

## 2. 共通の表現

- JSONはUTF-8。キーの重複、未知の必須語彙、NaN、Infinity、文字列化した数値、範囲外の数値を拒否する。未知のスキーマ版も拒否する。`schema_version` は整数 `1`。v1の入力では未定義フィールドを拒否し、読取り側は新旧レコードを版ごとの検証経路に渡す。互換変換は別版の明示的な処理で行う。
- IDは発行者が管理する論理IDとする。構成由来の `source_id` と `target_id` は許可リストの名前で、ホスト名、絶対パス、接続先を格納しない。構造化キーの各要素は独立して検証する。比較は型も含めて一致させる。
- UTCは RFC 3339 に沿った `YYYY-MM-DDTHH:MM:SS.ffffffZ`。欠落は必要な場合に `null` と理由を付ける。ナノ秒、バイト、tick、件数、周期番号、ordinalには0〜2^63−1の整数を使い、項目ごとの上限があれば小さい方を優先する。別ホストや別ブート、比較できない時計から得た単調時刻の差分を取らない。期限は収集側の単調時計で管理する。
- バイトの単位は `B`、procfsカウンタは `ticks`、割合は無次元の整数 `bp`（0〜10000で100%）。時刻の差やサイズ計算で整数の範囲を超えた入力は棄却し、値を置き換えない。

| 共通フィールド | 型 | 用途 |
|---|---|---|
| `schema_version`, `kind` | 整数、列挙 | 観測・イベント・推定・稼働状態に応じた契約 |
| `source_id`, `target_id`, `scope_revision` | 論理ID、論理ID、版ID | 入力元、対象、収集範囲と規則構成の版。対象を変更した場合は比較口径を再確定 |
| `boot_id`, `run_id`, `restore_generation` | ID（出所のbootが不明ならnull）、ID、ID | 出所の起動、収集プロセスの起動、現在の保存履歴。復元は新しい世代に切り替える |
| `observed_at`, `acquired_at` | UTCまたはnull、UTCまたはnull | 発生・測定と取得を分ける。外部出所の時刻がなければobserved_atはnull。未実行や事前拒否では両方null。開始した試行のacquired_atは結果を収集者が受け取った時刻を記録 |
| `clock_domain`, `sample_mono_ns` | ID、整数またはnull | ダイレクト測定の比較範囲。外部の発生時刻に収集側の単調時刻を割り当てない |
| `time_quality` | `verified` / `unknown` / `discontinuous` | 表示用UTCと比較可否の根拠。時計が逆転、スキュー上限外、ブート不明の場合は比較保留 |

これらの出所・時刻の項目は観測と、対象を伴うイベントで使用する。推定は調査時刻と参照リスト、稼働状態は収集側の更新時刻とブートを使用する。情報が欠けた場合は理由を添える。

## 3. 観測結果と状態の分離

観測は `observation_id`、整数 `cycle_seq`、`payload_type`、`payload`（値なしはnull）、`acquisition`、`quality`、`reason_code`（成功はnull、ほかは定義済みの理由コード）を持つ。ビジー率のような算出値は元の観測と計算の版を参照する。`acquisition` と現在値の判定、現在値と保存状態は別々に報告する。

| 軸 | 列挙と意味 |
|---|---|
| `acquisition` | `ok`、`partial`、`read_error`、`permission_denied`、`timeout`、`output_limit`、`not_run_budget`、`not_run_overrun`、`invalid_input`、`unsupported_version`、`disabled`。未実行には取得開始時刻を付けない |
| `quality` | `usable`、`partial`、`baseline_required`、`unknown`。値が検証できない場合はnullと理由を返す。上限到達を含むjournalの先頭連続分は、検証済みの範囲を明示して `partial` とできる |
| `observed_state` | `normal`、`abnormal`、`unknown`、`stale`。取得成功と基準がそろっているときだけ通常判定する |
| `persistence` | `committed`、`not_saved`、`commit_unknown`。独立した稼働状態表示に通知できる。SQLiteの確定履歴には確定した記録だけが見える |
| `collector_state` | `running`、`degraded`、`unknown`。DBを読めるか、書けるかはそれぞれ `true` / `false` / `null` |

CLIの `runtime` では、収集装置全体の稼働状態・DBの可読性と書込み可否・収集装置全体の失敗区分と、対象別の `coverage` を区別する。全体の状態は、CLIに許可された対象だけで再計算しない。対象別の要約は管理者設定で許可された `(source_id, target_id, scope_revision)` に絞り、全コマンドでJSONと端末表示に同じ制限を適用する。許可外の行や、それらの件数は表示しない。 `omitted` は発行元のサイズ制限による省略の有無を示す。表示対象にない行から取得・保存の結果を推定しない。

対象の最新試行、最後に成功・確定した観測、その判定の鮮度を別に保持する。失敗・未実行で最後の成功値を置き換えない。比較できる現在の最後の成功がなければ `unknown`。最後の成功があり、次の規則を順に適用する。

1. 時計と対象範囲が比較不能なら `unknown`。最後に成功した記録は履歴として示す。
2. 同じ時計領域で最後の成功からの経過が対象の `freshness_limit_ms` を超えれば `stale`。閾値ちょうどは鮮度範囲内。直近の取得失敗理由も残す。
3. 鮮度範囲内でも最新の対象別試行が失敗または未実行なら `unknown`。最後の値を現況と混同しない。
4. 最新の有効な観測で規則を満たすときは `normal` または `abnormal`。閾値は規則ごとに設定し、未評価の項目は `unknown`。

鮮度閾値は対象の予定観測間隔と許容間隔を基に設定する。30秒は収集周期であり、巡回対象すべての30秒ごとの観測を示さない。短時間のsystemd遷移の網羅性はjournal併用時も保証しない。

## 4. 入力元ごとの正規化

| 入力 | 最低限の意味 |
|---|---|
| CPU | `/proc/stat` の先頭CPU集約カウンタの user、nice、system、idle、iowait、irq、softirq、stealを足して総計を得る。guest・guest_nice列は集計に別加算しない。指標は差分総計のうち idle と iowait（待機扱い）の差分を除いた割合。stealを含むため、指標の名称を「非アイドル割合」とし実行時間との混同を避ける。整数bpは切捨て。初回、総差分0、使用列の後退、CPU集合・ブート・範囲の変化は基準値の採り直し。 iowaitが減る場合があるため補正値の捏造を避ける。 |
| メモリ | `MemTotal` と `MemAvailable` を読み、procfsのkB表記を1024倍してBへ変換。使用推定は `total_bytes-available_bytes`。必須項目なし、負値、availableがtotalを超える、totalが0の場合は値を確定できない。 |
| systemd | 固定引数で許可ユニットの `LoadState`、`ActiveState`、`SubState` を取得する。例示規則では loaded/active/running を正常、loaded/failed/failed を異常、not-foundを未確認とする。未対応の状態は規則が決まるまで判定を保留する。 |
| journal | 限定ヘルパーの出力からカーソル、起動、時刻、ユニット、優先度、存在する場合のメッセージIDを採用。優先度は0〜7、有効なメッセージIDは形式を検査。ログ本文は対象外。journal行だけからオンライン状態や障害原因は確定しない。 |

[Linuxのprocfs仕様](https://docs.kernel.org/filesystems/proc.html) [systemctlのshow](https://www.freedesktop.org/software/systemd/man/latest/systemctl.html)

## 5. イベント、欠測、IDと復元

- 収集開始時に `run_id` を生成し、`cycle_seq` を単調増加させる。直接入力の試行キーは `[restore_generation,run_id,cycle_seq,source_id,target_id,scope_revision]`。同じ試行結果を再送するときはキーと検証済み内容を変えない。別の試行に新しいキーを割り当てる。行IDは試行キーと行番号の組とし、journalは下記のバッチIDと連続内の行番号を使用する。
- `event_id` は `[restore_generation,trigger_kind,trigger_id,rule_id,rule_revision,event_type,ordinal]` の組。通常は `trigger_kind=observation` と `trigger_id=observation_id`。1件から複数生成する場合の `ordinal` は規則内の固定順。対象、前後の証拠ID、到達した状態、時刻と不確かさを保持する。観測なしの復旧・保存経路イベントは `trigger_kind=recovery` とし、後述の回復マーカーIDを使う。分類は `transition`、`gap`、`discontinuity`、`baseline_reset`、`storage_recovered`。
- 保持中の同じ観測の再送は同じIDで既存結果を返す。未登録キーでの再実行は、収集側が保持する同じ確定不明入力1件と同じ世代に限る。保持期限で証拠が除かれた旧試行や、現在も有効な要求に対応しない再送は、保存処理に入る前に再送期限切れとして拒否し確定点を進めない。新しい取得には別の試行キーを発行する。同じキーで検証済み内容が異なるときは競合として拒否し状態を進めない。回復が有効な証拠で確認された後に異常が観測されれば、新たな観測IDによる再発。欠測を挟む場合は観測できた両端を示し、途中の回復や再発の回数を推定しない。
- `gap` の `bounds` は最後の確定観測と次の確定観測を境界にする。片側不明はnullと理由。範囲内の異常発生時刻は不明とする。別ブート等で比較不能なら `discontinuity` とし、時間幅を算出しない。壁時計の逆転中も同じ単調領域で処理期限を測る。時刻順を比較できない観測をUTC順で状態遷移に適用しない。
- SQLiteでは試行結果、有効な観測、イベント、対象別の最終確定点、journalのバッチとカーソルを単一の書き手が一体確定する。 `commit_unknown` では検証済みの1入力のみを有界で保持し、キーと内容を再照合する。既存一致は確定済み、なしなら残予算内で同じ処理を再試行、異内容は競合で停止。接続や整合性・版を確認できない間は書込みを再開しない。揮発した未保存結果は履歴として復元しない。
- 対象別の最後の確定観測を保持し、復旧後は新しい確定観測との間を不明区間として扱う。復元は別ファイルでの検証と承認を経て、`restore_generation` を更新する。復元点より新しい旧世代の情報は履歴の連続性の根拠に使わない。新世代のjournalは範囲の末尾で基準を取り直す。

観測なしの回復マーカーIDは `[restore_generation,source_id,target_id,scope_revision,last_checkpoint_id,next_checkpoint_id,recovery_kind]`。確定点IDが不明ならnull。復旧前の確認済み境界と復旧後の境界から組を作り、マーカーとイベントを一体確定する。同じ組の再照合でイベントを重ねない。片側不明で確定した後に両端が分かった場合は、元マーカーを参照する新しい情報として保存する。どちらの境界も不明で永続化できない間は、稼働状態の要約を使う。

### journalのバッチと上限

`journal_stream_id` は入力元・許可された対象集合の版・ブートの組、`journal_generation` は再基準化を識別するID。`batch_id` は同じ世代・ストリーム内の検証済みバッチに一度付与する。`checkpoint_id` は現在の確定点を示す論理ID。バッチは `prior_checkpoint_id`、順序付きの行、終端カーソル、`continuity` を持つ。

1. 同一ストリームの確定カーソルへ `sd_journal_seek_cursor` を適用して行に移り、`sd_journal_test_cursor` が正値のときだけ同一エントリとして扱う。基準行は再度登録しない。カーソル文字列は不透明で、値の完全一致やハッシュを行の同一性に使わない。
2. アンカーが確認されたあと、完全に検証した先頭からの連続分だけを最大32件採用する。アンカーを含めて標準出力・標準エラー合計64 KiB、読取り3秒。行途中で切れた分とその後の行を捨て、確定した最後の完全行までのカーソルだけ進める。同じ世代・基準点で、新規行の存在を確認したものの上限や検証失敗のため1件も進めない試行が連続3回なら、縮退を通知し、そのストリームの取得を停止して構成の確認を待つ。正常な空バッチは失敗に数えず連続数をリセットする。取得自体の失敗で新規行の有無が不明な場合も空バッチと区別する。
3. バッチIDが既にあるときは内容一致を確認して同じ結果を返す。未登録バッチの `prior_checkpoint_id` が現行と違うときは再照会し、古い基準のバッチを適用しない。初回保存と再試行で、観測、イベント、バッチ受領、カーソルを分けて確定しない。
4. 読取りが正常でもアンカー不一致・行なしなら欠測範囲を記録する。負値や権限不足、期限超過、形式エラーの場合は取得失敗であり、消失を断定せず基準を維持する。消失、ブート変更、復元後は、承認範囲の末尾の行を新世代の基準とし、基準行を観測に含めずその後から再開する。新基準を取得できるまで状態不明。過去の確定状態がない初回だけ、現行ブートの直近15分以内を遡及できる。

[systemdのカーソル照合仕様](https://www.freedesktop.org/software/systemd/man/latest/sd_journal_get_cursor.html)

## 6. 版付き入力アダプターと稼働状態

各表のフィールドはすべて必須。nullを明記した場合だけnullを許す。以下はv1の受渡し用の許可フィールドとする。

| 要求 `adapter_request` | 型と条件 |
|---|---|
| `schema_version`, `kind`, `request_id` | 整数1、文字列`adapter_request`、重複しないID |
| `source_id`, `target_id`, `scope_revision`, `operation` | 許可済みの論理ID・版。操作は `read_cpu`、`read_mem`、`read_systemd`、`read_journal` |
| `read_scope` | オブジェクト。キーは `attributes`（操作別の許可項目IDの配列）、`boot_id`（IDまたはnull）、`checkpoint_id`（論理IDまたはnull）。journal以外のcheckpointはnull。対象範囲の実体は設定から解決する |
| `clock_domain`, `deadline_mono_ns`, `remaining_ms` | 同一の単調時計を検証できる場合だけ領域IDと期限。別時計では両方null。残り時間は常に正の整数msで渡し、収集側は自分の時計で停止・回収を監督する |
| `max_output_bytes`, `max_records` | 正の整数。外部読み取りのバイト上限は65,536以下、journalの新規件数上限は32以下 |

| 応答 `adapter_result` | 型と条件 |
|---|---|
| `schema_version`, `kind`, `request_id`, `source_id`, `target_id`, `scope_revision` | 整数1、文字列`adapter_result`、対応する要求と一致するIDと版 |
| `acquired_at`, `read_started_mono_ns`, `read_finished_mono_ns`, `clock_domain` | UTC、同じ領域の開始と終了を示す整数ns・領域ID。アダプター未実行では時刻と領域はすべてnull。終了を確認していない場合に限り終了nsはnull。別領域の比較に使用しない |
| `acquisition`, `quality`, `reason_code` | §3の列挙。成功時の理由はnull。失敗・部分成功時は取得分類に対応する列挙、または `counter_regressed`、`clock_discontinuous`、`anchor_lost`、`journal_stalled`。理由は本文や外部入力を含まない |
| `records`, `journal_checkpoint` | `records` は下記の規定行の有界配列。失敗・未実行では空配列、journalの検証済み先頭分は部分成功として扱える。`journal_checkpoint` はjournalで確定基準を照合または新しい基準行を検証できた場合だけオブジェクト、ほかはnull |

応答行の必須キーは `payload_type`（`cpu` / `memory` / `systemd` / `journal`）、`observed_at`（UTCまたはnull）、`time_quality`、`payload`。payloadの許可キーはCPUが `counters`（§4の8整数、単位ticks）と `cpu_set`（非負整数配列）、メモリが `total_bytes` と `available_bytes`（整数、B）、systemdが `load_state`、`active_state`、`sub_state`（検証した文字列）、journalが `cursor`（不透明文字列）、`boot_id`、`unit`、`priority`、`message_id`（ない場合null）。journal_checkpointは `stream_id`、`prior_checkpoint_id`（初回null）、`candidate_cursor`（不透明文字列）、`continuity`（`continuous` / `gap` / `unknown`）を持つ。ブート変更や末尾への再基準化で欠測がある場合は `gap`、基準が未確認でカーソルを進められない場合は `unknown` とする。上限で打ち切るまでにアンカーを照合でき、完全行を取得できたときは `acquisition=output_limit`、`quality=partial` とし、完全行の範囲だけを候補に載せる。カーソルの確定、batch_idの発行、観測の状態判定は単一書き手側で行う。

対象・属性を許可リストと照合し、応答に対して要求ID、版、レコード数、上限、許可フィールドの検証を行う。要求からホストパスや任意引数を受け取らない。タイムアウト・未実行の結果は収集側が発行してもよい。その場合も開始・終了と不明な時刻を上記のフィールドで区別する。

`runtime_status` は `schema_version`、収集側 `boot_id` と `run_id`、現在の `restore_generation`（DB世代を確認できなければnull）、`updated_at`、同じブートの更新用単調時刻、`collector_state`、読み書き可否、失敗分類、対象別欠測の有界な要約を持つ。別の私有実行時領域のJSONを原子的に更新し、8 KiB以内・置換用一時ファイル1件まで。状態が不在・不正・別ブート・60秒超過、または読取拒否なら状態不明を返す。有効な確定履歴は別枠で参照できる。coverage要約が収まらないときは詳細省略を明示する。

`inference` は `inference_id`、`created_at`、`disposition`（`hypothesis` / `withheld`）、主張、観測・イベントの世代付きID、支持根拠、反証条件、未知事項、次に必要な観測で構成する。破損した参照や権限外の出所があれば `withheld`。Phase 1の実装ゲートは観測・イベントと決定的な事実表示までとする。

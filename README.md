# 中文

## arthur-drive-client — 阿舍雲用戶端模組

給你的程式 `import` 的 Python 模組 `arthur_drive`，附命令列工具：把檔案存進阿舍雲、讀出來。host（放雲端資料夾的那台電腦）不在線時，寫入先存進這台裝置的本機佇列，host 回來後自動送達。這份文件分成兩個獨立的部分，請依需求閱讀:

- **[專案報告](#專案報告)**：為什麼這樣設計、遇到什麼問題、怎麼解的
- **[架設 SOP](#架設-sop)**：怎麼安裝、設定，程式裡怎麼用，有哪些指令，怎麼跑測試

這兩部分刻意分開，不要交叉閱讀；報告是背景知識，SOP 是操作手冊。

---

## 專案報告

### 這是什麼

Python 3.9 以上、只用標準函式庫的套件。它用阿舍雲服務的程式 API（`/api/v1`）存取雲端資料夾，每個程式一把金鑰。網址有兩種，模組本身不分：

- 公開入口 `https://<host 的名稱>.<tailnet>.ts.net`：經過 Funnel，這台裝置不必裝 Tailscale。要先在 host 的阿舍雲管理把這個程式設成「允許從網際網路連」，公開入口也要打開。
- 私人入口 `https://<host 的名稱>.<tailnet>.ts.net:8443`：經過 `tailscale serve`，這台裝置要裝 Tailscale、登入跟 host 同一個帳號。

這個模組多給的是本機佇列：host 睡著時先排隊、醒來補送。不用 Python 的程式不必用它，直接打 HTTP 就好（服務 README 的「程式也能走公開入口」有 curl 範例）。

最重要的設計前提：host 是一台會睡眠、斷線、關機的個人電腦，不是一直在線的雲端服務，所以「連不上」是常態，不是例外。

- 寫入（`put`、`delete`）一律先存進這台裝置的本機佇列，再照順序送到 host。host 不在時不丟例外，回「排隊中」，附上原因與 host 下一次上線的時段；host 回來後自動送達。
- 讀取（`get`、`read`、`list`、`stat`）要 host 在線，不在時丟 `HostOffline`。自己還在排隊的寫入讀得到。

### 系統架構

這個資料夾在專案裡的位置：

```
arthur-drive/                      （專案外層，本身不部署）
├── arthur-drive-host/             （阿舍雲服務；它的端對端測試會用到這個模組）
├── arthur-drive-client/           （這個資料夾）
│   ├── src/arthur_drive/
│   └── tests/
├── arthur-drive-manager/          （阿舍雲管理：在 host 上啟動並管理服務，程式的金鑰在這裡建）
└── arthur-drive-web/              （網頁）
```

模組裡的分層：

```
你的程式
  └─ Drive（drive.py）：put、delete、get、read、list、stat、status、flush、背景送件
       ├─ spool.py      本機佇列：SQLite＋每一筆寫入的內容複本；同一台裝置上的好幾個行程可以共用
       ├─ transport.py  HTTP（標準函式庫的 http.client）、逾時、把網路錯誤分類
       ├─ rules.py      逾時、再試的時間、重試間隔、回應分類、路徑規則（純計算，不碰網路與磁碟）
       └─ config.py     網址、金鑰、設定檔
              │ https://<host 的名稱>.<tailnet>.ts.net（公開入口）或 …:8443（私人入口）（Authorization: Bearer <金鑰>）
              ▼
       阿舍雲服務的程式 API /api/v1
```

資料放在哪裡：

```
~/.arthur-drive/<設定名稱>/          （每個設定名稱一份，預設 default）
├── profile.json                    網址與金鑰（macOS／Linux 上權限設成只有自己讀得到，下面的佇列也是）
└── spool/
    ├── spool.db                    SQLite（WAL）：ops 表一筆寫入一列；kv 表放租約、連線狀態、host 的資訊
    └── blobs/                      每一筆 put 的內容複本，送達後刪掉
```

### 寫入先落地，再照順序送

- `put` 先把內容複製進 `blobs/`（寫成 `.part`、fsync、換名），再寫進資料庫，所以資料庫裡有的一筆，內容一定是完整的。之後照編號順序送，host 確認收妥（大小與 SHA-256 都對）才標成送達、刪掉複本。程式當掉、電腦重開機，佇列都還在，下次接著送。
- 刻意的：即使 host 在線，也先複製一份再送。多一次本機的磁碟寫入，換來「`put` 回來之後，這份內容不會因為任何一方當掉而不見」，你的程式之後可以放心修改或刪掉原本的檔案。
- 參考的做法：persist-queue、Fluent Bit 的檔案緩衝、OpenTelemetry Collector 的持久佇列，都是「取出→處理→確認才移除」，斷線時落地到磁碟並設上限。不同的是它們滿了會丟掉資料；這裡佇列滿了（預設 5 GB）就拒絕新的寫入（`SpoolFull`），舊的不丟，新的也不會被默默丟掉。
- 照順序送（Workbox Background Sync 的做法）：最前面那一筆在等重試，後面的一起等，所以 host 上最後的結果跟一直在線時相同。被 host 拒絕的那一筆（例如位置跟資料夾衝突）不擋後面的，它停在佇列裡等你處理：重試或丟掉。之後同一個位置（或它底下、它的上層）又有新的寫入、而且送到了，舊的那一筆就自動標成「被取代」，不再送：不然重試時舊的「刪除資料夾」會把之後才放進去的檔案一起刪掉。新的寫入還沒送到時，重試照原本的順序排回去（先舊後新），結果本來就對。
- 同一路徑有更新的 `put` 時，還沒送出的舊內容就不送了；`delete` 會取代這個路徑與底下所有還沒送出的寫入。「同一路徑」用完全相同的字串比對：host 的檔名不分大小寫，但兩邊判斷大小寫的規則不完全一樣，寧可兩筆都照順序送（結果相同），也不要把不同的檔案誤當成同一個而少送一筆。
- Syncthing 論壇上有使用者回報：其中一台裝置睡著就不同步，闔上筆電前剛存的檔沒同步到。這裡的寫入先落地才傳，`status` 看得到最久的一筆等了多久，超過 48 小時會提出警告。
- 踩到的坑：你的程式和背景送件同時第一次打開一個新的佇列時，切換成 WAL 的那一步拿不到鎖會直接失敗，不照連線設定的時間等（實測 6 個行程同時打開，120 次裡失敗 12 次）。改成這一步自己重試，建資料表也放在同一個寫入交易裡，一次只有一個行程在建。

### host 不在時回「排隊中」，不丟例外

- host 不在時，程式一般不需要特別處理：`put` 回 `queued`，附上原因代碼（例如 `timeout`）、說明、host 現在或下一個上線時段（`next_window`），以及預定再試的時間（`retry_at`）。
- `put`、`delete` 預設最多等 60 秒，讓排在前面的寫入送完、輪到這一筆。`wait=0` 只排進佇列就回來；`wait=None` 等到送達或確定送不出去。正在傳的那一筆不會被 `wait` 打斷，只受逾時限制。
- 例外只留給「重送也沒用、要人處理」的情況：host 拒絕（`DriveRejected`，那一筆留在佇列）、佇列滿了（`SpoolFull`）、路徑不合規則（`ValueError`，不會進佇列）。

| `put` 的結果 `state` | 意思 |
|---|---|
| `stored` | host 收妥並核對過。`change` 說 host 做了什麼：`created`（新檔）、`replaced`（覆蓋，舊檔進 host 的垃圾桶）、`unchanged`（內容相同，沒有變動） |
| `queued` | 在本機佇列等著送；`reason`、`message`、`next_window`、`retry_at` 說明原因與時間 |
| `superseded` | 還沒送出之前，同一個位置有更新的寫入，這一筆不用送了 |
| `dropped` | 被手動丟掉（`queue drop`） |

`delete` 的結果相同，只是送達時是 `deleted`（`existed` 說原本在不在）。本來就不在也算成功。

### 什麼時候再試：照 host 的清醒時段排

- 一次連線失敗就記為離線，在下一次預定再試的時間之前不再連線（Martin Fowler 的 CircuitBreaker）。這段期間寫入直接排隊、讀取直接丟 `HostOffline`，不會每次都等 5 秒逾時。
- 下一次什麼時候再試，照 host 的清醒時段排。連上時從 `hello` 拿到接下來 14 天的時段，手上的資料超過 1 小時就重新問一次：

| 情況 | 多久後再試 |
|---|---|
| 現在在時段內 | 2 分鐘 |
| 現在在時段外 | 10 分鐘，或下一個時段開始後 45 秒（給電腦被叫醒、網路連上的時間），取先到的 |
| 還不知道時段（從沒連上過，或手上的時段已經過了） | 5 分鐘 |
| 金鑰被拒絕、佇列屬於另一個程式、協定版本不合（要人處理） | 固定 10 分鐘；換了金鑰就立刻再試 |

- 每個間隔都隨機 ±20%，免得好幾台裝置同時湧進來（AWS 的 Exponential Backoff And Jitter）。
- host 有回應但暫時做不到（503 忙碌、507 空間已滿、其他 5xx、429、408）：那一筆留在佇列，30 秒起每次加倍、最多 1 小時再試；host 給了 `Retry-After` 就至少等那麼久。
- 時段用 host 的時間算：每次 `hello` 記下 host 與這台裝置的時間差，這台的時鐘不準也會在對的時間再試。
- `flush()` 與 `status(probe=True)` 會立刻再試一次，不等排定的時間。

### 逾時：連線 5 秒，傳輸中 30 秒沒有進度

- host 睡著時，連線會一直等到逾時，所以連線（含 TLS 握手）最多等 5 秒。
- 連上之後，任何一次送出或接收超過 30 秒沒有進度就放棄，那一筆退回佇列（`stalled`）。只要資料在動，慢速網路傳大檔也不會被中斷。
- 踩到的坑：socket 的 `sendall` 逾時算的是整次呼叫的總時間，整個檔案一次送的話，大檔在慢速網路上一定逾時。所以分段送（每段 256 KB），逾時才等於「這麼久沒有進度」。

### 分得出是哪一邊的問題

每一種連不上的情況都有原因代碼，`status` 與 `queued` 的結果都會附上，讓你知道該去哪裡查：

| 原因代碼 | 意思 | 先檢查 |
|---|---|---|
| `dns` | 找不到 host 的名稱 | 網址有沒有打錯；這台裝置有沒有網路；走私人入口時，這台裝置的 Tailscale 開了、登入了沒 |
| `refused` | host 拒絕連線 | 網址的埠號對不對；host 上的服務開了沒；`tailscale serve`／`funnel` 設了沒 |
| `timeout` | 連線逾時 | host 是不是睡著、關機或斷線 |
| `stalled` | 傳輸中太久沒有進度 | 網路不穩，或 host 剛好睡著 |
| `dropped` | 連線中斷 | 同上 |
| `tls_verify` | HTTPS 憑證驗證失敗 | 網址的主機名稱對不對（要用 Tailscale 給的完整名稱） |
| `tls` | 加密連線失敗 | 同上 |
| `network` | 其他網路錯誤 | 這台裝置的網路 |
| `not_service` | 連到了，但回應的不是阿舍雲服務 | host 醒著但服務沒開，或網址不對 |
| `host_error` | host 回報內部錯誤 | host 上的服務紀錄 |
| `auth` | 金鑰被拒絕 | 金鑰打錯、已經換過，或這個程式在 host 上被停用了 |
| `public_not_allowed` | 走公開入口，但這個程式沒被允許從網際網路連 | host 的阿舍雲管理 →「程式」→「允許從網際網路連」；或改用私人入口的網址 |
| `public_disabled` | 走公開入口，但公開入口關閉中 | host 的阿舍雲管理 →「設定」→ 打開公開入口 |
| `mismatch` | 本機佇列屬於另一個程式 | 不同的程式要用不同的設定名稱 |
| `incompatible` | host 的協定版本跟這個模組不相容 | 更新 arthur-drive |

不是阿舍雲服務給的回應（沒有阿舍雲的錯誤代碼，例如 host 醒著但服務沒開時 `tailscale serve` 回的 502）一律當成「連不上」：寫入留在佇列，不會被當成 host 拒絕了這一筆。`public_disabled` 也一樣留在佇列；`public_not_allowed` 跟 `auth` 一樣要人處理，每 10 分鐘試一次。host 睡著時經過 Funnel 會收到什麼還沒實測，對應到哪個原因代碼要等實測後確認。

### 好幾個行程共用一個佇列：租約

- 你的程式與背景送件可以共用同一個設定名稱的佇列。要送的行程先拿租約（存在 `spool.db`），同時只有一個行程在送；拿著租約的行程當掉，2 分鐘後別人可以接手。內容複本只由拿著租約的行程刪除。
- 另一個行程正在送時，`put`、`flush` 每秒看一次自己那一筆送到了沒，最多等到 `wait` 用完。
- 送件途中要延長租約，每次延長都是一次寫入磁碟（SQLite 的交易），所以最多每 30 秒延長一次，不是每送一筆就延長；大量送件時，寫入磁碟的次數因此少了約三分之一。
- 延長租約用的是跟租約同一個時鐘：電腦睡了一段時間醒來，下一次檢查一定會延長，租約已經被別的行程接手就會發現，並中止這次上傳（那一筆留在佇列）。

### 背景送件：閒著時只讀一次佇列

- host 回來時誰負責送？呼叫 `put`、`delete`、`flush` 的當下，會順便把排在前面的一起送；程式一直開著的話，用 `start_agent()` 在背景送；也可以另外開著 `python -m arthur_drive agent`。
- 背景送件的節奏：有要送的但 host 不在時，睡到下一次再試的時間，一次最多睡 10 分鐘，電腦睡眠或時鐘調整之後不會睡過頭太久。佇列空著時，每 30 秒看一次本機佇列，接手別的行程排進來卻沒有送的寫入（例如 `put(wait=0)`，或送到一半就結束的行程）。
- 檢查所有定時工作時發現：原本背景送件每 30 秒醒來，不管有沒有事做都拿一次、放一次租約（各是一次 fsync 過的寫入），加上兩次讀取；閒著的裝置每小時約 246 次寫入磁碟。改成先讀一次佇列，沒事做就不拿租約；整理佇列資料夾（清掉沒有紀錄的檔案、過期的紀錄）每 10 分鐘一次。現在閒著時每小時 120 次讀取、約 18 次寫入，而且都不連 host。
- `close()` 會馬上叫醒在別的執行緒跑的背景送件（`start_agent()` 開的，或沒給 `stop` 的 `run_agent()`），不用等它睡醒。

### Windows 上按 Ctrl+C 要馬上停

- Windows 上，主執行緒卡在 `Event.wait()` 時收不到 Ctrl+C 與 Ctrl+Break，要等它自己醒來才處理（[CPython gh-74157](https://github.com/python/cpython/issues/74157)）。背景送件一次可能睡 10 分鐘，按了 Ctrl+C 卻要等那麼久才停。
- 所以在 Windows 的主執行緒上分段等，每段最多 1 秒；其他執行緒與其他系統照常一次等完。
- `agent` 指令把 Ctrl+C、Ctrl+Break、SIGTERM 都接到同一個停止事件：正在傳的那一筆中止、留在佇列，下次再送。

### 每個請求各用一條連線

- 同一個 `Drive` 可以給好幾個執行緒共用。每個請求各用一條連線，用完的閒置連線（最多 2 條）留給下一個請求重用。鎖只保護閒置連線的清單，拿著鎖時不做任何網路動作，所以背景上傳一個大檔時，同時進行的讀取不用排在它後面。
- 重用的閒置連線已經被 host 關掉時，換一條新連線重送一次。所有請求都可以安全重送：上傳帶著檢查碼，同樣的內容再送一次結果不變；刪除本來就不在的東西也算成功。
- 上傳到一半被 host 關掉連線時，先試著讀回應：host 可能是先回了拒絕（例如空間已滿）才關連線，這樣分得出是「被拒絕」還是「斷線」。

### 較晚才失敗的舊請求，不能蓋掉比它新的成功

- 連線狀態（在不在線、下一次什麼時候再試）存在佇列的資料庫裡，同一個設定名稱的所有執行緒與行程共用。
- 踩到的坑：兩個執行緒同時發請求，較早開始的那個在它自己的連線上逾時，但失敗得比較晚，晚於另一個請求成功的時間。它把狀態蓋成「連不上」之後，所有寫入都直接排隊、等到下一次再試的時間，即使 host 明明在線。
- 改成每個請求開始時拿一個遞增的序號，跟 host 說上話時記下最新的序號；失敗的請求如果開始得比最後一次說上話還早，就只當成那條連線自己的問題，不改連線狀態，下一次送件會再確認。用序號不用時鐘：時鐘的解析度不夠分先後。

### 讀取：看得到自己還在排隊的寫入，下載可以接續

- `stat`、`list`、`get`、`read` 會把還沒送出的寫入疊上去：host 不在時存的檔案列得出來（`pending=True`），`get` 直接從佇列拿內容；還沒送出的刪除，會讓那個項目看起來已經不在（`NotFound`）。
- 下載先寫成 `<檔名>.<隨機>.arthur-part`，完整收到並 fsync 之後才換名，所以目的地不會出現半個檔案；暫存檔名每次不同，同時有兩個下載到同一個目的地也不會互相截斷（最後換名的那一個留下）。
- 下載中斷時用 `Range` 加 `If-Range: <ETag>` 從斷點接續，同一次 `get` 最多接續 3 次；檔案在中斷期間被換掉的話，host 會從頭給，就從頭寫。收到的大小跟 host 說的不符時丟 `IntegrityError`。

### 路徑：先用 host 的規則檢查，再進佇列

- 遠端路徑用 `/` 分隔，從這個程式在 host 上的根資料夾（預設 `apps/<程式名稱>`）算起。
- 跟 host 的路徑安全層用同一套規則（host 是 Windows，檔名照 Windows 的規則）：不能有反斜線、`.` 或 `..`、空的段落（`a//b`）、`<>:"|?*` 與控制字元、結尾的句點或空白、裝置名稱（`CON`、`NUL`、`COM1` 等，連帶副檔名的寫法也算），每段最多 255 個字元。
- 在這裡先擋（丟 `ValueError`），不可能成功的寫入就不會進了佇列才被拒絕。
- 名稱一律轉成 Unicode NFC：macOS 給的檔名常是 NFD，不轉的話會在 host 上變成看起來一樣、其實不同的兩個檔案。

### 只用標準函式庫，支援 Python 3.9

- 刻意不加任何相依套件（`pyproject.toml` 的 `dependencies = []`）：這個模組要裝進別的程式裡，不能跟它們的套件版本打架；任何有 Python 的裝置都裝得起來。
- HTTP 用 `http.client`，HTTPS 憑證用 `ssl.create_default_context()` 驗證。Tailscale 的 HTTPS 憑證是 Let's Encrypt 發的，一般的憑證庫都認得。
- Python 3.9 與 3.10 的 `datetime.fromisoformat` 不認得結尾的 `Z`，而 host 給的時間都是 `…Z`，所以先換成 `+00:00` 再解析。
- 測試在 Python 3.12 與 3.10 上全部跑過；3.9 只用 3.9 的文法解析過全部原始碼與測試，還沒有實際在 3.9 上執行。

- HTTPS 的信任（`tls.py`）：Windows 上 `ssl.create_default_context()` 會把憑證庫的「中繼憑證授權單位」（CA 區，Windows 順手存下來的中繼憑證）也當成信任的起點：某個根憑證被移除或不再信任之後，它底下存過的中繼憑證在 Python 裡仍然被信任；那裡也常留著過期的交互簽署憑證，OpenSSL 選到它就回「certificate has expired」。所以在 Windows 上只信任「受信任的根憑證授權單位」（ROOT 區）裡可以驗證伺服器的憑證，信任範圍跟 Windows 的根憑證清單一致；代價是沒附上中繼憑證的伺服器會連不上（Tailscale 的 `ts.net` 有附）。其他系統照 Python 的預設。

### 參考的他人經驗

| 出處 | 他們遇到／學到的 | 這裡怎麼用 |
|---|---|---|
| [persist-queue](https://pypi.org/project/persist-queue)、[Fluent Bit](https://docs.fluentbit.io/manual/4.1/administration/buffering-and-storage)、[OpenTelemetry Collector](https://opentelemetry.io/docs/collector/resiliency/) | 取出→處理→確認才移除；斷線時落地到磁碟並設上限；滿了會丟資料 | 本機佇列；滿了明確拒絕（`SpoolFull`），不丟資料 |
| [Workbox Background Sync](https://developer.chrome.com/docs/workbox/modules/workbox-background-sync) | 照順序重送；只有網路失敗才重送 | 照順序送；錯誤分成連不上、稍後再試、要人處理三類 |
| [Syncthing 論壇](https://forum.syncthing.net/t/syncthing-wol/11689) | 其中一台睡著就不同步；闔上筆電前剛存的檔沒同步到 | 寫入先落地才傳；`status` 看得到每筆等了多久 |
| [Martin Fowler：CircuitBreaker](https://www.martinfowler.com/bliki/CircuitBreaker.html) | 對方不通時先停止嘗試，隔一段時間再探 | 記住 host 不在，下一次再試的時間之前不連線 |
| AWS：[Exponential Backoff And Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)、[Timeouts, retries and backoff with jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter) | 重試要拉長間隔、加抖動、有逾時 | 所有再試的間隔 ±20%；退避 30 秒到 1 小時；連線與傳輸各有逾時 |
| [shettyhari/Personal-cloud-storage](https://github.com/shettyhari/Personal-cloud-storage) | 電腦睡著時雲端就是離線，介面要照實說 | 離線是明確的狀態，附原因代碼與下一個時段 |
| [Tailscale：UpSnap 做 Wake-on-LAN](https://tailscale.com/blog/wake-on-lan-tailscale-upsnap) | Tailscale 叫不醒睡著的電腦 | 不嘗試叫醒 host，照它的清醒時段排再試 |
| [CPython gh-74157](https://github.com/python/cpython/issues/74157) | Windows 上主執行緒的鎖等待收不到 Ctrl+C | 主執行緒上分段等，每段最多 1 秒 |

### 檔案結構

```
arthur-drive-client/
├── pyproject.toml              套件設定（沒有任何相依套件）
├── requirements-dev.txt        開發與測試用（pytest，版本鎖定）
├── pytest.ini
├── src/arthur_drive/
│   ├── __init__.py             對外的名稱：Drive、各種結果、例外
│   ├── __main__.py             python -m arthur_drive
│   ├── drive.py                Drive：寫入、讀取、狀態、送件、背景送件
│   ├── spool.py                本機佇列
│   ├── transport.py            HTTP、逾時、網路錯誤分類
│   ├── rules.py                逾時、再試的時間、重試間隔、回應分類、路徑規則（純計算）
│   ├── config.py               網址、金鑰、設定檔、資料夾位置
│   ├── errors.py               例外
│   ├── cli.py                  命令列
│   └── timeutil.py             時間：一律 UTC，給人看時轉成本地時間
└── tests/
    ├── conftest.py             假時鐘、在記憶體裡照私人入口規格回應的假 host
    ├── test_transport.py       本機的小伺服器照劇本回應或故意出錯，測真的 HTTP 連線
    └── test_*.py               其他單元測試
```

### 已知限制

- 沒有讀取快取：host 不在時讀不到（自己還在排隊的寫入除外）。
- 大檔不分塊續傳：上傳中斷後，下次從頭送那一筆（檔案多半在 100 MB 以內）。
- 本機佇列的路徑比對分大小寫：先後 `put` 了 `a.txt` 與 `A.txt`，兩筆都會照順序送（host 上的結果相同，只是多傳一次）。
- 一個設定名稱只給一個程式用：佇列裡還有某個程式沒送出的寫入時，換成另一個程式的金鑰會被擋下來（`mismatch`）。
- 刪除的回應在路上斷掉、之後重送時，host 回「本來就不在」，`DeleteResult.existed` 會是 `False`，雖然其實是第一次就刪掉了（檔案確實在 host 的垃圾桶裡）。
- 自己給了 `stop` 事件給 `run_agent(stop)`、卻只呼叫 `close()` 的話，要等背景送件這一次睡醒才停（最多 10 分鐘）。要馬上停就設定那個事件，或改用 `start_agent()`。
- 不走 HTTP proxy：直接連 host 的位址，不讀 `HTTPS_PROXY` 這類環境變數。
- 測試都在 Windows 上跑。macOS 與 Linux 用的是同一份只靠標準函式庫的程式，但還沒有實際測過。

---

# 架設 SOP / Setup Guide

## Part A. 環境需求

- Python 3.9 以上；Windows、macOS、Linux 都可以。確認版本：Windows 上 `py --version`，macOS／Linux 上 `python3 --version`。
- 從 host 那邊拿到兩樣東西：網址與這個程式的金鑰（阿舍雲管理的「程式」頁 →「新增程式…」）。這兩樣要在 host 上先做好，步驟在專案外層 README 的「上線 SOP」。網址照你走哪個入口：
  - 公開入口（建議，這台裝置不必裝 Tailscale）：`https://<host 的名稱>.<tailnet>.ts.net`。在阿舍雲管理的「程式」頁選這個程式、按「允許從網際網路連」，公開入口也要打開。
  - 私人入口：`https://<host 的名稱>.<tailnet>.ts.net:8443`。這台裝置要裝 Tailscale，並用跟 host 同一個帳號登入。
  - `<host 的名稱>.<tailnet>.ts.net` 在 host 上阿舍雲管理的「檢查」頁「機器名稱」那一項。

## Part B. 安裝

### 1. 裝進你的程式用的 Python

把 `arthur-drive-client` 資料夾複製到這台裝置，然後：

```powershell
python -m pip install ./arthur-drive-client
```

- 你的程式有自己的虛擬環境的話（給一個專案專用的一份 Python 與套件，通常是專案裡的 `.venv` 資料夾），把 `python` 換成那個環境裡的 Python：Windows 上是 `.venv\Scripts\python`，macOS／Linux 上是 `.venv/bin/python`。
- macOS／Linux 沒有 `python` 這個指令的話，用 `python3`。
- 裝好之後，`python -m arthur_drive --version` 會印出 `arthur-drive 0.3.0`。

### 2. 開發這個模組時

```powershell
cd arthur-drive-client
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
```

`requirements-dev.txt` 會裝 pytest（版本鎖定），並用 `-e .` 以「可編輯」的方式裝這個模組：改了原始碼不用重裝。

## Part C. 設定連線

### 1. 建立設定檔

```powershell
python -m arthur_drive --profile diary setup --url https://<host 的名稱>.<tailnet>.ts.net
```

- 走私人入口的話，網址後面加 `:8443`。
- `--profile` 是設定名稱，是全域選項，要寫在 `setup` 前面。一個程式用一個設定名稱，每個設定名稱有自己的本機佇列。名稱用英數字、`-` 與 `_`，最多 40 個字，第一個字要是英數字；不給就是 `default`。
- 畫面會請你貼上金鑰（不會顯示出來）。也可以用 `--key-file diary.key` 從檔案讀，或事先設好環境變數 `ARTHUR_DRIVE_KEY`。不要把金鑰直接打在指令裡，那樣會留在指令歷史。
- 設定存在 `~/.arthur-drive/diary/profile.json`（Windows 上是 `C:\Users\<你的帳號>\.arthur-drive\diary\profile.json`）；macOS／Linux 上權限設成只有自己讀得到。
- 存好之後會實際連一次。看到「連線成功：程式「diary」，根資料夾 apps/diary」就好了；看到「設定已存好，但現在連不上：…」表示設定存好了，只是 host 現在不在，後面的說明會告訴你原因。

### 2. 或用環境變數

不想存設定檔的話（例如在排程工作或容器裡跑），設 `ARTHUR_DRIVE_URL` 與 `ARTHUR_DRIVE_KEY`（要一起設），程式裡用 `Drive.from_env()`。本機佇列一樣放在 `~/.arthur-drive/<設定名稱>/spool/`，設定名稱來自 `ARTHUR_DRIVE_PROFILE`（預設 `default`）。

### 3. 確認

```powershell
python -m arthur_drive --profile diary status --probe
```

`--probe` 會現在實際連一次。「狀態」那一行寫著現在的情況；連不上時照這張表查：

| 狀態裡寫的 | 怎麼辦 |
|---|---|
| 找不到 host 的名稱 | 網址有沒有打錯；走私人入口時，這台裝置的 Tailscale 開了、登入了沒 |
| host 拒絕連線 | host 上的服務開了沒；`tailscale serve`／`funnel` 設了沒 |
| 沒有被允許從網際網路連 | host 的阿舍雲管理 →「程式」→ 選這個程式 →「允許從網際網路連」 |
| 公開入口關閉中 | host 的阿舍雲管理 →「設定」→ 打開公開入口 |
| 連線逾時 | host 是不是睡著、關機或斷線；在它的清醒時段內再試 |
| 連到了，但回應的不是阿舍雲服務 | host 醒著但服務沒開，或網址不對 |
| 金鑰被拒絕 | 重新執行 `setup`，貼上正確的金鑰；或在 host 上用 `arthur-drive-host app list` 看這個程式是不是被停用了 |
| HTTPS 憑證驗證失敗 | 網址要用 Tailscale 給的完整名稱。macOS 上用 python.org 安裝檔裝的 Python，網址沒錯也出現這個的話，執行一次「應用程式 → Python 3.x → Install Certificates.command」 |

## Part D. 在程式裡使用

### 1. 存檔與讀取

```python
from arthur_drive import Drive, HostOffline

with Drive.from_profile("diary") as drive:          # 或 Drive.from_env()
    # 存檔：本機檔案的路徑、bytes，或用 "rb" 開啟的檔案
    result = drive.put("report.pdf", "2026/report.pdf")
    print(result.state, result.message)             # stored；或 queued：host 不在，先存在本機佇列

    drive.put(b"hello", "notes/hello.txt", wait=0)  # 只排進佇列就回來
    drive.delete("notes/old.txt")                   # 進 host 的垃圾桶；本來就不在也算成功

    # 讀取要 host 在線
    try:
        data = drive.read("notes/hello.txt")        # bytes
        drive.get("2026/report.pdf", "downloads")   # downloads 是已經存在的資料夾，或直接給檔案路徑
        for entry in drive.list("2026"):            # 資料夾在前
            print(entry.type, entry.name, entry.size, entry.pending)
    except HostOffline as exc:
        print(exc.message)                          # 為什麼連不上、什麼時候再試
```

### 2. 一直開著的程式：背景送件

```python
drive = Drive.from_profile("diary")
drive.start_agent()     # 開一個背景執行緒：host 回來就把佇列送出去
...
drive.close()           # 程式結束前：停掉背景送件；還沒送出的留在佇列，下次再送
```

跑完就結束的程式（例如排程執行的腳本）不必做什麼：下一次 `put`、`delete`、`flush` 會順便把排在前面的一起送。也可以在這台裝置上另外開著 `python -m arthur_drive --profile diary agent`，host 一回來就送。

### 3. 方法總覽

| 方法 | 做什麼 |
|---|---|
| `put(source, remote, *, wait=60)` | 存檔，回 `PutResult` |
| `delete(remote, *, wait=60)` | 刪除（進 host 的垃圾桶），回 `DeleteResult` |
| `get(remote, dest)` | 下載到 `dest`（檔案路徑，或已經存在的資料夾），回實際存的位置 |
| `read(remote)` | 讀進記憶體，回 `bytes` |
| `list(remote="")` | 列出資料夾（預設是程式的根資料夾），回 `Entry` 的清單 |
| `stat(remote, *, checksum=False)` | 一個檔案或資料夾的資訊；`checksum=True` 另外請 host 算 SHA-256 |
| `status(*, probe=False)` | 在不在線、為什麼不在、幾筆在等、最久等了多久、下一個時段，回 `Status` |
| `flush(*, wait=60)` | 現在就把佇列送出去，回 `FlushResult` |
| `queue()`、`retry(op_id=None)`、`drop(op_id)` | 看佇列、把被拒絕的重新排回（不給編號就是全部）、丟掉一筆 |
| `start_agent()`、`stop_agent()`、`run_agent(stop=None)` | 背景送件：開背景執行緒、停掉它、在目前的執行緒上一直送 |
| `close()` | 停掉背景送件、關掉連線與佇列（用 `with` 時自動呼叫） |

- `Drive(url, key, *, profile="default", home=None, spool_dir=None, spool_limit=...)` 可以直接給網址與金鑰。`home` 改放設定與佇列的資料夾，`spool_dir` 直接指定佇列的位置，`spool_limit` 改佇列的上限（bytes，預設 5 GB）。
- 同一個 `Drive` 可以給多個執行緒共用；同一個設定名稱可以給多個行程共用（同時只有一個在送）。

### 4. 例外

| 例外 | 什麼時候 | 怎麼辦 |
|---|---|---|
| `ValueError` | 遠端路徑不合規則（這筆不會進佇列） | 改路徑 |
| `SpoolFull` | 本機佇列滿了，這次的寫入沒有存進來 | 等 host 上線把佇列送出去，或用 `queue drop` 清掉不要的 |
| `DriveRejected` | host 收到但拒絕（例如位置跟資料夾衝突）。寫入的話，那一筆留在佇列，不擋後面的 | 看 `message`；用 `queue retry` 或 `queue drop` 處理 |
| `NotFound` | 要讀的東西不存在（`DriveRejected` 的一種） | — |
| `KeyRejected` | 讀取時金鑰被拒絕（`DriveRejected` 的一種）。寫入不丟這個，會排隊並在 `status` 標出 | 重新 `setup`，換成正確的金鑰 |
| `HostOffline` | 讀取時 host 連不上；`reason`、`next_window`、`next_probe_at` 說明原因與時間 | 稍後再讀 |
| `HostBusy` | 讀取時 host 在線，但暫時做不到（忙碌、內部錯誤） | 稍後再讀 |
| `IntegrityError` | 下載的大小跟 host 說的不符 | 再下載一次 |
| `ConfigError` | 設定不完整或不正確；讀取時遇到佇列屬於另一個程式、協定版本不合 | 看 `message` |

除了 `ValueError`，其他都是 `DriveError` 的子類別。訊息都是可以直接給人看的中文。

## Part E. 命令列指令總覽

都是 `python -m arthur_drive [--profile <設定名稱>] [--home <資料夾>] [-v] <指令>`。全域選項要寫在指令前面。安裝後也可以直接打 `arthur-drive`，不過 Windows 上要那個 Python 的 `Scripts` 資料夾在 PATH 裡才找得到。

| 指令 | 做什麼 |
|---|---|
| `setup --url <網址> [--key-file <檔案>]` | 第一次設定：網址與金鑰 |
| `status [--probe]` | 在不在線、幾筆在等、下一個時段；`--probe` 現在實際連一次 |
| `put <本機檔案> <遠端位置> [--wait <秒>]` | 存檔；遠端位置以 `/` 結尾時沿用本機的檔名 |
| `get <遠端位置> [<本機位置>]` | 下載（預設存到目前的資料夾） |
| `ls [<遠端資料夾>]` | 列出資料夾；還沒送出的寫入標成「排隊中」 |
| `stat <遠端位置> [--checksum]` | 看一個檔案或資料夾；`--checksum` 另外顯示 SHA-256 |
| `rm <遠端位置> [--wait <秒>]` | 刪除（進 host 的垃圾桶） |
| `flush [--wait <秒>]` | 現在就把佇列送出去（預設等到送完或確定送不出去） |
| `agent` | 一直開著，在背景送佇列（Ctrl+C 結束） |
| `queue [list]` | 列出還沒送出與被拒絕的寫入 |
| `queue retry <編號>`、`queue retry --all` | 把被拒絕的寫入重新排回 |
| `queue drop <編號> --yes` | 丟掉一筆寫入（內容也會清掉） |

- `put` 與 `rm` 的 `--wait` 預設 60 秒。
- `-v` 顯示每一步的紀錄；`agent` 一律顯示。
- 結束代碼：成功是 0；連不上、被拒絕或其他錯誤是 1（訊息印在標準錯誤）；按 Ctrl+C 中斷是 130。

## Part F. 環境變數總覽

| 變數 | 必填 | 說明 |
|---|---|---|
| `ARTHUR_DRIVE_URL` | 否 | 阿舍雲的網址（公開入口或私人入口）；要跟 `ARTHUR_DRIVE_KEY` 一起設 |
| `ARTHUR_DRIVE_KEY` | 否 | 這個程式的金鑰（`ad_` 開頭） |
| `ARTHUR_DRIVE_PROFILE` | 否 | 設定名稱，預設 `default` |
| `ARTHUR_DRIVE_HOME` | 否 | 放設定與佇列的資料夾，預設 `~/.arthur-drive` |

網址與金鑰從哪裡來，前面的優先：

1. 程式直接給：`Drive(url, key)`。
2. `Drive.from_env()`：`ARTHUR_DRIVE_URL` 與 `ARTHUR_DRIVE_KEY`；兩個都沒設的話，改用設定檔。
3. 設定檔：`<ARTHUR_DRIVE_HOME>/<設定名稱>/profile.json`（`Drive.from_profile()`，或 `setup` 寫的）。

命令列給了 `--profile` 時一律用那個設定檔；沒給的話，跟 `Drive.from_env()` 一樣。

## Part G. 跑測試

```powershell
cd arthur-drive-client
.venv\Scripts\python -m pytest
```

- 全部 145 個測試，大約 7 秒。大部分用假的時鐘與在記憶體裡模擬的 host；`test_transport.py` 在本機起一個小伺服器，照劇本回應或故意出錯，測真的 HTTP 連線。
- 標成 `slow` 的 2 個測試會等真的連線失敗（幾秒）；跳過它們：`.venv\Scripts\python -m pytest -m "not slow"`。
- 測試只用臨時資料夾，不會碰到你真的 `~/.arthur-drive`。
- 要在別的 Python 版本上測，用那個版本另外建一個虛擬環境，例如 `py -3.10 -m venv .venv310`，再照 Part B 的第 2 步安裝。

---

# English

## arthur-drive-client — The arthur-drive Client Module

A Python module, `arthur_drive`, for your programs to `import`, with a command-line tool: it stores files in arthur-drive and reads them back. While the host (the PC that holds the cloud folder) is offline, writes are first saved to a local queue on this device and delivered automatically once the host is back. This document has two independent parts; read whichever you need:

- **[Project Report](#project-report)**: why it is designed this way, what went wrong, how it was fixed
- **[Setup Guide](#setup-guide)**: how to install and configure it, how to use it from a program, what commands exist, how to run the tests

The two parts are deliberately separate; don't read them interleaved. The report is background knowledge; the guide is an operating manual.

---

## Project Report

### What This Is

A standard-library-only package for Python 3.9 and later. It reaches the cloud folder through the service's program API (`/api/v1`), with one key per program. There are two addresses, and the module treats them the same:

- The public entrance `https://<host name>.<tailnet>.ts.net`: through Funnel, so this device doesn't need Tailscale. The program must first be set to "允許從網際網路連" (allow from the internet) in the manager on the host, and the public entrance must be on.
- The private entrance `https://<host name>.<tailnet>.ts.net:8443`: through `tailscale serve`, so this device needs Tailscale, signed in to the same account as the host.

What this module adds is the local queue: while the host sleeps, writes wait and are delivered once it wakes. Programs not written in Python don't need it and can call HTTP directly (the service README's "Programs can use the public entrance too" has curl examples).

The most important design premise: the host is a personal computer that sleeps, loses its connection and shuts down, not an always-on cloud service, so "can't reach the host" is the normal case, not an exception.

- Writes (`put`, `delete`) always go into a local queue on this device first, then to the host in order. While the host is away they raise no exception; they return "queued", with the reason and the host's next online window, and are delivered automatically once the host is back.
- Reads (`get`, `read`, `list`, `stat`) need the host online and raise `HostOffline` otherwise. Your own writes that are still queued can be read.

### System Architecture

Where this folder sits in the project:

```
arthur-drive/                      (project shell, not deployed itself)
├── arthur-drive-host/             (the service; its end-to-end tests use this module)
├── arthur-drive-client/           (this folder)
│   ├── src/arthur_drive/
│   └── tests/
├── arthur-drive-manager/          (the manager: starts and manages the service on the host; program keys are created here)
└── arthur-drive-web/              (the web app)
```

Layers inside the module:

```
Your program
  └─ Drive (drive.py): put, delete, get, read, list, stat, status, flush, background delivery
       ├─ spool.py      local queue: SQLite + a copy of each write's content; several processes on one device can share it
       ├─ transport.py  HTTP (the standard library's http.client), timeouts, classifying network errors
       ├─ rules.py      timeouts, retry times, backoff, response classification, path rules (pure calculation, no network or disk)
       └─ config.py     address, key, profiles
              │ https://<host name>.<tailnet>.ts.net (public entrance) or …:8443 (private entrance) (Authorization: Bearer <key>)
              ▼
       the service's program API /api/v1
```

Where data lives:

```
~/.arthur-drive/<profile name>/      (one per profile name, default "default")
├── profile.json                    address and key (on macOS/Linux, readable by you only)
└── spool/
    ├── spool.db                    SQLite (WAL): the ops table has one row per write; the kv table holds the lease, connection state and host info
    └── blobs/                      a copy of each put's content, deleted after delivery
```

### Writes land locally first, then go out in order

- `put` first copies the content into `blobs/` (written as `.part`, fsynced, renamed) and only then records it in the database, so any write the database lists has complete content. Writes are then sent in id order, and one is marked delivered, and its copy deleted, only after the host confirms it (size and SHA-256 both match). If the program crashes or the PC reboots, the queue is still there and delivery picks up where it left off.
- Deliberately, the content is copied first even when the host is online. One extra local disk write buys this: once `put` returns, the content cannot be lost because either side crashes, and your program is free to change or delete the original file.
- Prior approaches: persist-queue, Fluent Bit's filesystem buffering and the OpenTelemetry Collector's persistent queue all do "take → process → remove only on acknowledgement" and buffer to disk with a limit while disconnected. The difference is that they drop data when full; here a full queue (5 GB by default) refuses new writes (`SpoolFull`): old writes are never dropped, and new ones are never dropped silently.
- In order (Workbox Background Sync's approach): while the first write waits for a retry, the ones behind it wait too, so the final state on the host is the same as if it had been online all along. A write the host rejects (for example, its location clashes with a folder) doesn't hold up the rest; it stays in the queue for you to deal with: retry or drop. Once a newer write to the same location (or below it, or above it) reaches the host, the old one is marked superseded and never sent: otherwise a retried old "delete folder" would also delete files put there later. If the newer write has not been sent yet, a retry puts the old one back in its original order (old first, then new), which gives the right result anyway.
- A newer `put` to the same path means the older content, if not yet sent, is no longer sent; a `delete` replaces every unsent write to that path and below it. "Same path" means the exact same string: the host's file names are case-insensitive, but the two sides don't apply case rules in exactly the same way, so it is better to send both in order (same result) than to mistake two different files for one and skip a write.
- Users on the Syncthing forum have reported that nothing syncs while one device sleeps, and that a file saved just before closing a laptop lid never synced. Here writes land locally before they are sent, `status` shows how long the oldest write has waited, and it warns after 48 hours.
- Bug hit: when your program and the background delivery open a new queue for the first time at the same moment, the switch to WAL fails immediately if it can't get the lock, instead of waiting for the connection's timeout (measured with 6 processes opening at once: 12 failures in 120 runs). That step now retries by itself, and the tables are created inside a single write transaction, so only one process builds them at a time.

### "Queued" instead of an exception while the host is away

- While the host is away, a program usually needs no special handling: `put` returns `queued`, with a reason code (such as `timeout`), an explanation, the host's current or next online window (`next_window`) and when the next retry is planned (`retry_at`).
- `put` and `delete` wait at most 60 s by default, for the writes ahead to go out and this one's turn to come. `wait=0` returns as soon as the write is queued; `wait=None` waits until it is delivered or certainly can't be. The write being sent is never cut off by `wait`, only by the timeouts.
- Exceptions are kept for cases where resending won't help and a person must act: the host rejected the write (`DriveRejected`; the write stays in the queue), the queue is full (`SpoolFull`), or the path breaks the rules (`ValueError`; it never enters the queue).

| `put` result `state` | Meaning |
|---|---|
| `stored` | The host received and verified it. `change` says what the host did: `created` (new file), `replaced` (overwrote; the old file went to the host's trash), `unchanged` (same content, nothing changed) |
| `queued` | Waiting in the local queue; `reason`, `message`, `next_window` and `retry_at` explain why and when |
| `superseded` | Before it went out, a newer write to the same location arrived; this one no longer needs sending |
| `dropped` | Dropped by hand (`queue drop`) |

`delete` results are the same, except a delivered delete is `deleted` (`existed` says whether it was there). Deleting something already gone counts as success.

### When to retry: by the host's awake schedule

- One failed connection marks the host offline, and nothing connects again before the next planned retry (Martin Fowler's CircuitBreaker). Meanwhile writes queue immediately and reads raise `HostOffline` immediately, without waiting out a 5 s timeout every time.
- The next retry follows the host's awake schedule. On connecting, the client gets the windows for the next 14 days from `hello`, and asks again once what it has is more than an hour old:

| Situation | Retry after |
|---|---|
| Inside a window | 2 minutes |
| Outside a window | 10 minutes, or 45 s after the next window starts (time for the PC to wake and get online), whichever comes first |
| Schedule unknown (never connected, or the known windows have run out) | 5 minutes |
| Key rejected, queue belongs to another program, protocol mismatch (a person must act) | Every 10 minutes; immediately once the key changes |

- Every interval is randomized by ±20% so several devices don't rush in at once (AWS's Exponential Backoff And Jitter).
- When the host answers but can't do it right now (503 busy, 507 out of space, other 5xx, 429, 408), that write stays queued and is retried after 30 s, doubling each time up to 1 hour; if the host sends `Retry-After`, it waits at least that long.
- Windows are computed in the host's time: every `hello` records the difference between the host's clock and this device's, so a device with a wrong clock still retries at the right time.
- `flush()` and `status(probe=True)` retry immediately instead of waiting for the planned time.

### Timeouts: 5 s to connect, 30 s without progress during a transfer

- While the host sleeps, a connection attempt waits until it times out, so connecting (including the TLS handshake) waits at most 5 s.
- Once connected, any send or receive that makes no progress for 30 s is abandoned and the write goes back to the queue (`stalled`). As long as data keeps moving, large files over slow networks are not cut off.
- Bug hit: a socket's `sendall` timeout covers the whole call, so sending a whole file in one call would always time out for large files on slow networks. Bodies are sent in pieces (256 KB each), so the timeout really means "this long without progress".

### Telling whose problem it is

Every way of failing to connect has a reason code, included in `status` and in `queued` results, so you know where to look:

| Reason code | Meaning | Check first |
|---|---|---|
| `dns` | The host's name can't be found | Is the address typed correctly; does this device have a network; through the private entrance, is Tailscale on and signed in on this device |
| `refused` | The host refused the connection | Is the port in the address right; is the service running on the host; is `tailscale serve` / `funnel` set up |
| `timeout` | Connection timed out | Is the host asleep, shut down or offline |
| `stalled` | No progress for too long mid-transfer | Unstable network, or the host just fell asleep |
| `dropped` | Connection dropped | Same as above |
| `tls_verify` | HTTPS certificate verification failed | Is the host name in the address right (use the full name Tailscale gives) |
| `tls` | Encrypted connection failed | Same as above |
| `network` | Other network error | This device's network |
| `not_service` | Connected, but the answer didn't come from the arthur-drive service | The host is awake but the service isn't running, or the address is wrong |
| `host_error` | The host reported an internal error | The service log on the host |
| `auth` | Key rejected | Mistyped key, key replaced since, or this program disabled on the host |
| `public_not_allowed` | Through the public entrance, but this program isn't allowed to connect from the internet | Manager on the host → 程式 (Programs) → 「允許從網際網路連」 (allow from the internet); or use the private entrance address |
| `public_disabled` | Through the public entrance, but the public entrance is off | Manager on the host → 設定 (Settings) → turn the public entrance on |
| `mismatch` | The local queue belongs to another program | Different programs need different profile names |
| `incompatible` | The host's protocol version doesn't match this module | Update arthur-drive |

An answer that didn't come from the arthur-drive service (no arthur-drive error code, such as the 502 `tailscale serve` returns while the host is awake but the service isn't running) always counts as "can't reach the host": the write stays queued and is never treated as rejected by the host. `public_disabled` also keeps writes queued; `public_not_allowed`, like `auth`, needs a person and is retried every 10 minutes. What a request through Funnel gets while the host sleeps has not been measured yet, so which reason code it maps to is still to be confirmed.

### Several processes sharing one queue: the lease

- Your program and the background delivery can share the queue of one profile name. A process that wants to deliver first takes the lease (stored in `spool.db`), so only one process delivers at a time; if the holder crashes, another can take over after 2 minutes. Content copies are deleted only by the process holding the lease.
- While another process delivers, `put` and `flush` check every second whether their own write has gone out, until `wait` runs out.
- During delivery the lease must be renewed, and every renewal is a disk write (an SQLite transaction), so it is renewed at most every 30 s rather than before every write; bulk delivery now writes to disk about a third less often.
- Renewal uses the same clock as the lease: when the PC wakes after sleeping for a while, the next check always renews, notices if another process has taken over, and aborts the upload (the write stays queued).

### Background delivery: one queue read while idle

- Who sends when the host comes back? `put`, `delete` and `flush` also send whatever is queued ahead of them; a program that stays open can call `start_agent()` to deliver in the background; or keep `python -m arthur_drive agent` running separately.
- The rhythm of background delivery: when there is something to send but the host is away, it sleeps until the next planned retry, at most 10 minutes at a time, so it doesn't oversleep after the PC sleeps or the clock changes. While the queue is empty, it checks the local queue every 30 s and takes over writes other processes queued but didn't send (for example `put(wait=0)`, or a process that exited mid-delivery).
- Found while checking every periodic task: background delivery used to wake every 30 s and, whether or not there was work, take and release the lease (one fsynced write each) plus two reads; an idle device made about 246 disk writes an hour. Now it reads the queue once and doesn't take the lease when there is nothing to do, and tidying the queue folder (removing files with no record, expired records) happens every 10 minutes. An idle device now makes 120 reads and about 18 writes an hour, none of them contacting the host.
- `close()` immediately wakes background delivery running on another thread (started by `start_agent()`, or `run_agent()` called without `stop`) instead of waiting for it to wake up.

### Ctrl+C on Windows must stop at once

- On Windows, a main thread blocked in `Event.wait()` doesn't see Ctrl+C or Ctrl+Break until the wait ends ([CPython gh-74157](https://github.com/python/cpython/issues/74157)). Background delivery may sleep 10 minutes at a time, so Ctrl+C could take that long to stop it.
- So on the Windows main thread the wait is sliced, at most 1 s per slice; other threads and other systems wait in one go as usual.
- The `agent` command connects Ctrl+C, Ctrl+Break and SIGTERM to the same stop event: the write in flight is aborted and stays queued for next time.

### One connection per request

- One `Drive` can be shared by several threads. Each request uses its own connection, and idle connections (up to 2) are kept for the next request to reuse. A lock protects only the list of idle connections, and nothing touches the network while holding it, so a large background upload doesn't make reads at the same time wait behind it.
- When a reused idle connection turns out to have been closed by the host, the request is resent once on a new connection. Every request is safe to resend: uploads carry a checksum, so sending the same content again changes nothing, and deleting something already gone counts as success.
- When the host closes the connection mid-upload, the client first tries to read a response: the host may have answered with a rejection (out of space, for example) before closing, which tells "rejected" apart from "dropped".

### A late failure of an older request must not overwrite a newer success

- The connection state (online or not, when to retry next) lives in the queue's database, shared by all threads and processes using the same profile name.
- Bug hit: two threads send requests at once; the one that started first times out on its own connection, but fails later than the other request succeeded. Once it overwrote the state with "can't reach the host", every write queued immediately and waited for the next planned retry, even though the host was plainly online.
- Now every request takes an increasing sequence number when it starts, and every successful contact with the host records the latest number; a failed request that started before the last successful contact counts only as a problem with its own connection, leaves the connection state alone, and the next delivery checks again. A sequence number rather than the clock: the clock's resolution can't tell them apart.

### Reads: your own queued writes are visible; downloads resume

- `stat`, `list`, `get` and `read` overlay unsent writes: files stored while the host was away show up in listings (`pending=True`) and `get` takes their content straight from the queue; an unsent delete makes the item look gone (`NotFound`).
- Downloads are written to `<name>.<random>.arthur-part` and renamed only once complete and fsynced, so a half file never appears at the destination; the temporary name differs every time, so two downloads to the same destination do not truncate each other (the last one to be renamed wins).
- An interrupted download resumes with `Range` plus `If-Range: <ETag>`, up to 3 times per `get`; if the file was replaced during the interruption, the host sends it from the start and it is rewritten from the start. If the size received doesn't match what the host said, `IntegrityError` is raised.

### Paths: checked against the host's rules before entering the queue

- Remote paths are separated by `/` and start from this program's root folder on the host (by default `apps/<program name>`).
- They follow the same rules as the host's path safety layer (the host runs Windows, so Windows naming rules apply): no backslashes, no `.` or `..`, no empty segments (`a//b`), no `<>:"|?*` or control characters, no trailing dot or space, no device names (`CON`, `NUL`, `COM1` and so on, including forms with an extension), and at most 255 characters per segment.
- Checking here (raising `ValueError`) means a write that could never succeed doesn't sit in the queue only to be rejected later.
- Names are always converted to Unicode NFC: macOS often gives file names in NFD, and without this the host would end up with two files that look the same but are different.

### Standard library only, Python 3.9 supported

- Deliberately no dependencies (`dependencies = []` in `pyproject.toml`): this module is installed into other programs and must not fight their package versions; it installs on any device that has Python.
- HTTP uses `http.client`, and HTTPS certificates are verified with `ssl.create_default_context()`. Tailscale's HTTPS certificates are issued by Let's Encrypt, which ordinary certificate stores recognise.
- `datetime.fromisoformat` in Python 3.9 and 3.10 doesn't accept a trailing `Z`, and the host's times all end in `Z`, so it is replaced with `+00:00` before parsing.
- The tests all pass on Python 3.12 and 3.10; for 3.9, all source and test files have only been parsed with the 3.9 grammar, not actually run on 3.9.

- HTTPS trust (`tls.py`): on Windows, `ssl.create_default_context()` also treats the certificate store's Intermediate Certification Authorities (the CA store, intermediates Windows caches on its own) as trust anchors: after a root is removed or distrusted, intermediates cached under it are still trusted by Python, and expired cross-signed certificates often linger there, which makes OpenSSL report "certificate has expired". So on Windows only the server-authentication certificates in Trusted Root Certification Authorities (the ROOT store) are trusted, matching Windows' own root list; the cost is that servers which don't send their intermediates can't be reached (Tailscale's `ts.net` does send them). Other systems use Python's default.

### Prior Art

| Source | What they ran into / learned | How it's used here |
|---|---|---|
| [persist-queue](https://pypi.org/project/persist-queue), [Fluent Bit](https://docs.fluentbit.io/manual/4.1/administration/buffering-and-storage), [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/resiliency/) | Take → process → remove only on acknowledgement; buffer to disk with a limit while disconnected; data is dropped when full | The local queue; when full it refuses clearly (`SpoolFull`) and drops nothing |
| [Workbox Background Sync](https://developer.chrome.com/docs/workbox/modules/workbox-background-sync) | Replay in order; only network failures are retried | Sent in order; errors sorted into can't-reach, retry-later and needs-a-person |
| [Syncthing forum](https://forum.syncthing.net/t/syncthing-wol/11689) | Nothing syncs while one device sleeps; a file saved just before closing a laptop lid never synced | Writes land locally before sending; `status` shows how long each has waited |
| [Martin Fowler: CircuitBreaker](https://www.martinfowler.com/bliki/CircuitBreaker.html) | When the other side is down, stop trying and probe again later | Remember the host is away; don't connect before the next planned retry |
| AWS: [Exponential Backoff And Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/), [Timeouts, retries and backoff with jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter) | Retries need growing intervals, jitter and timeouts | Every retry interval ±20%; backoff from 30 s to 1 hour; separate timeouts for connecting and transferring |
| [shettyhari/Personal-cloud-storage](https://github.com/shettyhari/Personal-cloud-storage) | When the PC sleeps the cloud is offline, and the interface should say so | Offline is an explicit state, with a reason code and the next window |
| [Tailscale: Wake-on-LAN with UpSnap](https://tailscale.com/blog/wake-on-lan-tailscale-upsnap) | Tailscale can't wake a sleeping PC | No attempt to wake the host; retries follow its awake schedule |
| [CPython gh-74157](https://github.com/python/cpython/issues/74157) | Lock waits on the Windows main thread don't see Ctrl+C | Sliced waits on the main thread, at most 1 s each |

### File Structure

```
arthur-drive-client/
├── pyproject.toml              package settings (no dependencies at all)
├── requirements-dev.txt        for development and tests (pytest, pinned)
├── pytest.ini
├── src/arthur_drive/
│   ├── __init__.py             public names: Drive, the result types, the exceptions
│   ├── __main__.py             python -m arthur_drive
│   ├── drive.py                Drive: writes, reads, status, delivery, background delivery
│   ├── spool.py                local queue
│   ├── transport.py            HTTP, timeouts, network error classification
│   ├── rules.py                timeouts, retry times, backoff, response classification, path rules (pure calculation)
│   ├── config.py               address, key, profiles, folder locations
│   ├── errors.py               exceptions
│   ├── cli.py                  command line
│   └── timeutil.py             time: always UTC, converted to local time for people
└── tests/
    ├── conftest.py             fake clock, an in-memory fake host that answers per the private entrance spec
    ├── test_transport.py       a small local server answers per script or fails on purpose, testing real HTTP connections
    └── test_*.py               other unit tests
```

### Known Limitations

- No read cache: nothing can be read while the host is away (except your own queued writes).
- No chunked resumable uploads: an interrupted upload sends that write from the start next time (files are mostly under 100 MB).
- The local queue compares paths case-sensitively: after `put` of `a.txt` and then `A.txt`, both are sent in order (same result on the host, just sent twice).
- One profile name per program: while the queue holds unsent writes of one program, switching to another program's key is blocked (`mismatch`).
- If the response to a delete is lost on the way and the delete is resent, the host answers "already gone" and `DeleteResult.existed` is `False`, although the first attempt did delete it (the file really is in the host's trash).
- If you pass your own `stop` event to `run_agent(stop)` and then only call `close()`, background delivery stops when its current sleep ends (at most 10 minutes). To stop at once, set that event, or use `start_agent()` instead.
- No HTTP proxy: it connects to the host's address directly and doesn't read environment variables such as `HTTPS_PROXY`.
- Tests run on Windows only. macOS and Linux run the same standard-library-only code, but haven't actually been tested.

---

# Setup Guide

## Part A. Requirements

- Python 3.9 or later, on Windows, macOS or Linux. Check the version: `py --version` on Windows, `python3 --version` on macOS/Linux.
- Two things from the host: the address and this program's key (the manager's 程式 (Programs) page → 「新增程式…」 (Add program…)). Both have to be done on the host first; the steps are in the "Setup Guide" of the project's top-level README. The address depends on which entrance you use:
  - The public entrance (recommended; this device needs no Tailscale): `https://<host name>.<tailnet>.ts.net`. On the manager's 程式 (Programs) page, select the program and press 「允許從網際網路連」 (allow from the internet); the public entrance must be on too.
  - The private entrance: `https://<host name>.<tailnet>.ts.net:8443`. This device needs Tailscale, signed in with the same account as the host.
  - `<host name>.<tailnet>.ts.net` is the 機器名稱 (machine name) item on the 檢查 (Checks) page of the manager on the host.

## Part B. Installation

### 1. Install into the Python your program uses

Copy the `arthur-drive-client` folder to this device, then:

```powershell
python -m pip install ./arthur-drive-client
```

- If your program has its own virtual environment (a copy of Python and packages just for one project, usually the `.venv` folder in the project), replace `python` with that environment's Python: `.venv\Scripts\python` on Windows, `.venv/bin/python` on macOS/Linux.
- On macOS/Linux without a `python` command, use `python3`.
- Once installed, `python -m arthur_drive --version` prints `arthur-drive 0.3.0`.

### 2. When developing this module

```powershell
cd arthur-drive-client
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
```

`requirements-dev.txt` installs pytest (pinned) and installs this module "editable" with `-e .`: changes to the source need no reinstall.

## Part C. Connecting

### 1. Create a profile

```powershell
python -m arthur_drive --profile diary setup --url https://<host name>.<tailnet>.ts.net
```

- For the private entrance, add `:8443` to the address.

- `--profile` is the profile name. It is a global option and goes before `setup`. Use one profile name per program; each profile name has its own local queue. Names use letters, digits, `-` and `_`, up to 40 characters, starting with a letter or digit; without it the name is `default`.
- You'll be asked to paste the key (it isn't shown). You can also read it from a file with `--key-file diary.key`, or set the `ARTHUR_DRIVE_KEY` environment variable beforehand. Don't type the key into the command itself, where it would stay in the command history.
- The profile is saved to `~/.arthur-drive/diary/profile.json` (on Windows, `C:\Users\<your account>\.arthur-drive\diary\profile.json`); on macOS/Linux it is made readable by you only.
- After saving, it connects once. 「連線成功：程式「diary」，根資料夾 apps/diary」 (connected: program "diary", root folder apps/diary) means you're done; 「設定已存好，但現在連不上：…」 (saved, but can't connect right now: …) means the profile is saved but the host is away at the moment, and the rest of the message says why.

### 2. Or use environment variables

If you'd rather not save a profile (for example in a scheduled task or a container), set `ARTHUR_DRIVE_URL` and `ARTHUR_DRIVE_KEY` (both together) and use `Drive.from_env()` in the program. The local queue still lives in `~/.arthur-drive/<profile name>/spool/`, with the profile name from `ARTHUR_DRIVE_PROFILE` (default `default`).

### 3. Check

```powershell
python -m arthur_drive --profile diary status --probe
```

`--probe` connects once right now. The 「狀態」 (status) line says what is going on; if it can't connect, look it up here:

| The status says | What to do |
|---|---|
| 找不到 host 的名稱 (host name not found) | Is the address typed correctly; through the private entrance, is Tailscale on and signed in on this device |
| host 拒絕連線 (connection refused) | Is the service running on the host; is `tailscale serve` / `funnel` set up |
| 沒有被允許從網際網路連 (not allowed from the internet) | Manager on the host → 程式 (Programs) → select the program → 「允許從網際網路連」 |
| 公開入口關閉中 (public entrance off) | Manager on the host → 設定 (Settings) → turn the public entrance on |
| 連線逾時 (connection timed out) | Is the host asleep, shut down or offline; try again during its awake window |
| 連到了，但回應的不是阿舍雲服務 (connected, but not the arthur-drive service) | The host is awake but the service isn't running, or the address is wrong |
| 金鑰被拒絕 (key rejected) | Run `setup` again and paste the right key; or check with `arthur-drive-host app list` on the host whether this program is disabled |
| HTTPS 憑證驗證失敗 (certificate verification failed) | The address must use the full name Tailscale gives. With Python from the python.org installer on macOS, if this appears even though the address is right, run "Applications → Python 3.x → Install Certificates.command" once |

## Part D. Using It from a Program

### 1. Storing and reading

```python
from arthur_drive import Drive, HostOffline

with Drive.from_profile("diary") as drive:          # or Drive.from_env()
    # store: a local file path, bytes, or a file opened with "rb"
    result = drive.put("report.pdf", "2026/report.pdf")
    print(result.state, result.message)             # stored; or queued: the host is away, saved in the local queue

    drive.put(b"hello", "notes/hello.txt", wait=0)  # return as soon as it is queued
    drive.delete("notes/old.txt")                   # into the host's trash; already gone counts as success

    # reads need the host online
    try:
        data = drive.read("notes/hello.txt")        # bytes
        drive.get("2026/report.pdf", "downloads")   # downloads is an existing folder, or give a file path
        for entry in drive.list("2026"):            # folders first
            print(entry.type, entry.name, entry.size, entry.pending)
    except HostOffline as exc:
        print(exc.message)                          # why it can't connect, when it will retry
```

### 2. Programs that stay open: background delivery

```python
drive = Drive.from_profile("diary")
drive.start_agent()     # start a background thread: when the host is back, send the queue
...
drive.close()           # before the program exits: stop background delivery; unsent writes stay queued for next time
```

Programs that run and exit (such as scheduled scripts) need nothing extra: the next `put`, `delete` or `flush` also sends whatever is queued ahead. You can also keep `python -m arthur_drive --profile diary agent` running on the device so writes go out as soon as the host is back.

### 3. Methods

| Method | What it does |
|---|---|
| `put(source, remote, *, wait=60)` | Store a file; returns `PutResult` |
| `delete(remote, *, wait=60)` | Delete (into the host's trash); returns `DeleteResult` |
| `get(remote, dest)` | Download to `dest` (a file path, or an existing folder); returns where it was saved |
| `read(remote)` | Read into memory; returns `bytes` |
| `list(remote="")` | List a folder (the program's root folder by default); returns a list of `Entry` |
| `stat(remote, *, checksum=False)` | Describe a file or folder; `checksum=True` also asks the host for its SHA-256 |
| `status(*, probe=False)` | Online or not, why not, how many writes wait, the oldest wait, the next window; returns `Status` |
| `flush(*, wait=60)` | Send the queue now; returns `FlushResult` |
| `queue()`, `retry(op_id=None)`, `drop(op_id)` | Show the queue, requeue rejected writes (all of them without an id), drop one write |
| `start_agent()`, `stop_agent()`, `run_agent(stop=None)` | Background delivery: start a background thread, stop it, deliver continuously on the current thread |
| `close()` | Stop background delivery, close connections and the queue (called automatically with `with`) |

- `Drive(url, key, *, profile="default", home=None, spool_dir=None, spool_limit=...)` takes the address and key directly. `home` changes the folder for profiles and queues, `spool_dir` sets the queue location directly, and `spool_limit` changes the queue limit (bytes, 5 GB by default).
- One `Drive` can be shared by several threads; one profile name can be shared by several processes (only one delivers at a time).

### 4. Exceptions

| Exception | When | What to do |
|---|---|---|
| `ValueError` | The remote path breaks the rules (the write never enters the queue) | Fix the path |
| `SpoolFull` | The local queue is full; this write was not saved | Wait for the host to come online and drain the queue, or remove unwanted writes with `queue drop` |
| `DriveRejected` | The host received the request but refused it (for example, the location clashes with a folder). For a write, it stays in the queue without holding up the rest | Read `message`; handle it with `queue retry` or `queue drop` |
| `NotFound` | What you tried to read doesn't exist (a kind of `DriveRejected`) | — |
| `KeyRejected` | The key was rejected on a read (a kind of `DriveRejected`). Writes don't raise this; they queue and `status` flags it | Run `setup` again with the right key |
| `HostOffline` | The host can't be reached on a read; `reason`, `next_window` and `next_probe_at` explain why and when | Read again later |
| `HostBusy` | On a read, the host is online but can't do it right now (busy, internal error) | Read again later |
| `IntegrityError` | The downloaded size doesn't match what the host said | Download again |
| `ConfigError` | The settings are incomplete or wrong; or, on a read, the queue belongs to another program or the protocol versions don't match | Read `message` |

Apart from `ValueError`, all are subclasses of `DriveError`. Messages are in Chinese, written to be shown to people as they are.

## Part E. Command Line

All are `python -m arthur_drive [--profile <profile name>] [--home <folder>] [-v] <command>`. Global options go before the command. Once installed you can also type `arthur-drive` directly, but on Windows only if that Python's `Scripts` folder is on PATH.

| Command | What it does |
|---|---|
| `setup --url <address> [--key-file <file>]` | First-time setup: address and key |
| `status [--probe]` | Online or not, how many writes wait, the next window; `--probe` connects once now |
| `put <local file> <remote location> [--wait <seconds>]` | Store a file; a remote location ending in `/` keeps the local file name |
| `get <remote location> [<local location>]` | Download (to the current folder by default) |
| `ls [<remote folder>]` | List a folder; unsent writes are marked 「排隊中」 (queued) |
| `stat <remote location> [--checksum]` | Describe a file or folder; `--checksum` also shows the SHA-256 |
| `rm <remote location> [--wait <seconds>]` | Delete (into the host's trash) |
| `flush [--wait <seconds>]` | Send the queue now (by default waits until done or until it certainly can't be sent) |
| `agent` | Keep running and send the queue in the background (Ctrl+C to stop) |
| `queue [list]` | List unsent and rejected writes |
| `queue retry <id>`, `queue retry --all` | Requeue rejected writes |
| `queue drop <id> --yes` | Drop one write (its content is removed too) |

- `--wait` for `put` and `rm` defaults to 60 s.
- `-v` shows a log line for every step; `agent` always does.
- Exit codes: 0 on success; 1 when the host can't be reached, the request is rejected, or any other error (the message goes to standard error); 130 when interrupted with Ctrl+C.

## Part F. Environment Variables

| Variable | Required | Description |
|---|---|---|
| `ARTHUR_DRIVE_URL` | No | The arthur-drive address (public or private entrance); set together with `ARTHUR_DRIVE_KEY` |
| `ARTHUR_DRIVE_KEY` | No | This program's key (starts with `ad_`) |
| `ARTHUR_DRIVE_PROFILE` | No | Profile name, default `default` |
| `ARTHUR_DRIVE_HOME` | No | Folder for profiles and queues, default `~/.arthur-drive` |

Where the address and key come from, earlier ones first:

1. Given by the program: `Drive(url, key)`.
2. `Drive.from_env()`: `ARTHUR_DRIVE_URL` and `ARTHUR_DRIVE_KEY`; if neither is set, the profile is used instead.
3. The profile: `<ARTHUR_DRIVE_HOME>/<profile name>/profile.json` (`Drive.from_profile()`, or written by `setup`).

On the command line, `--profile` always means that profile; without it, the command line behaves like `Drive.from_env()`.

## Part G. Running the Tests

```powershell
cd arthur-drive-client
.venv\Scripts\python -m pytest
```

- 145 tests in all, about 7 s. Most use a fake clock and a host simulated in memory; `test_transport.py` starts a small local server that answers per script or fails on purpose, to test real HTTP connections.
- The 2 tests marked `slow` wait for real connection failures (a few seconds); to skip them: `.venv\Scripts\python -m pytest -m "not slow"`.
- Tests use temporary folders only and never touch your real `~/.arthur-drive`.
- To test on another Python version, create a separate virtual environment with that version, for example `py -3.10 -m venv .venv310`, then install as in Part B step 2.

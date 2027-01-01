# mysql-cdc-engine

輕量級 MySQL CDC 引擎，**不需要 Kafka**。直接讀 binlog，轉換成統一 JSON 事件，廣播到多個 sink（file / MongoDB / ClickHouse / 目標 MySQL）。

```
MySQL (.1)
    │ binlog (ROW format, GTID)
    ▼
mysql-cdc-engine (.2)
    ├── mysql-binlog-connector-rust  ← binlog 解析
    ├── information_schema          ← 解析真實欄位名 / 主鍵 / 型別
    ├── checkpoint                  ← GTID/position 持久化（斷點續傳）
    ├── reconnect                   ← 指數退避自動重連
    └── 廣播分發                     ← 每個事件送到所有 sink
    ▼
Sink（可多組，同時運行）
    ├── file      → JSONL（除錯用）
    ├── stdout    → 標準輸出
    ├── mongo     → 每表一個 collection，按主鍵 upsert
    ├── clickhouse→ 自動建 ReplacingMergeTree 表
    └── mysql     → 寫入目標 MySQL（須 mirror 來源 schema）
```

## 功能

- **binlog 解析**：INSERT / UPDATE / DELETE / DDL，支援 MySQL 5.6~8.4
- **真實欄位名**：ROW format 不含欄位名，引擎自動查 `information_schema` 補上欄位名、主鍵、MySQL 型別（CDC 帳號需 `SELECT` 權限）
- **GTID 模式**：斷線後精確恢復，不丟不重（at-least-once）
- **自動重連**：指數退避（1s → 2s → 4s → ... → 60s 上限）
- **Checkpoint**：原子寫入（tmp + rename），不怕 crash 半寫入
- **多 sink 廣播**：`[[sink]]` 可接多組，每個事件送到全部 sink；單一 sink 失敗不影響其他
- **過濾**：可指定只 capture 特定 database / table

## 快速開始

### 方式 A：Docker（最簡單，含測試用 MySQL + MongoDB + ClickHouse）

```bash
# 一鍵啟動：MySQL 8.0（GTID）+ MongoDB 7 + ClickHouse 24.3 + CDC engine
docker compose up -d --build

# 看 CDC engine 日誌
docker compose logs -f cdc-engine

# 測試：對 MySQL 做變更
docker compose exec mysql mysql -uroot -prootpass --default-character-set=utf8mb4 shop -e "
  INSERT INTO products (id, name, price, stock) VALUES (1, '測試', 100, 1);
  UPDATE products SET stock = 0 WHERE id = 1;
  DELETE FROM products WHERE id = 1;
"

# 看三個 sink 的結果
cat data/cdc-events.jsonl                                    # file
docker compose exec mongo mongosh --quiet recs --eval "db.products.find()"        # mongo
docker compose exec clickhouse clickhouse-client --query \
  "SELECT * FROM recs.products FINAL WHERE _cdc_op != 3"     # clickhouse

# 停止
docker compose down          # 加 -v 清掉資料 volume
```

> `config.docker.toml` 預設啟用 file + mongo + clickhouse + mysql 四個 sink。

### 方式 B：直接執行（接你已有的 MySQL）

#### 1. MySQL 端準備（在來源機器）

```sql
-- 確認 binlog 開啟
SHOW VARIABLES LIKE 'log_bin';        -- 必須 ON
SHOW VARIABLES LIKE 'binlog_format';  -- 必須 ROW
SHOW VARIABLES LIKE 'gtid_mode';      -- 建議 ON

-- 建立 CDC 帳號（只允許 CDC 機器 IP）
CREATE USER 'cdc'@'192.168.x.2' IDENTIFIED BY 'your_password';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc'@'192.168.x.2';
-- 解析欄位名/主鍵需要讀 information_schema：
GRANT SELECT ON *.* TO 'cdc'@'192.168.x.2';
FLUSH PRIVILEGES;
```

> 若從 replica 讀取，replica 需開 `log_replica_updates=ON`。

#### 2. 編譯 + 設定 + 執行

```bash
cargo build --release
# 編輯 config.toml（見下方設定參考）
./target/release/mysql-cdc-engine config.toml
```

## 設定參考

```toml
[mysql]
url = "mysql://cdc:your_password@192.168.x.1:3306"
server_id = 10001        # 同一台 MySQL 上所有 replication client 必須唯一
use_gtid = true          # 建議 true：斷線精確恢復

[engine]                 # 全部有預設值，可省略
heartbeat_interval_secs = 5
read_timeout_secs = 60
reconnect_min_delay_secs = 1
reconnect_max_delay_secs = 60
checkpoint_flush_interval_secs = 5
checkpoint_path = "data/checkpoint.json"

[filter]
databases = ["shop"]     # 空 = 全部 database
tables = []              # 空 = 全部 table

# === Sink：廣播每個事件到所有 sink ===

[[sink]]                 # file（JSONL，除錯）
type = "file"
path = "data/cdc-events.jsonl"
buffer_flush_events = 100

[[sink]]                 # stdout
type = "stdout"

[[sink]]                 # MongoDB：每表一個 collection，按主鍵 upsert
type = "mongo"
url = "mongodb://mongo:27017"
database = "recs"

[[sink]]                 # ClickHouse：自動建 ReplacingMergeTree 表
type = "clickhouse"
url = "http://clickhouse:8123"
database = "recs"
user = "default"
password = ""

[[sink]]                 # 目標 MySQL：須 mirror 來源 schema（相同主鍵/唯一鍵）
type = "mysql"
url = "mysql://user:pass@target-host:3306"
database = "recs"
```

### server_id 怎麼挑

`server_id` 是**你自己選整數**，不是查來的。CDC engine 連上 MySQL 時自稱一個「replica」並報告這個編號，同一台 MySQL 上不能重複：

- 範圍 `1 ~ 4294967295`（不能用 0，也不能是英文/名稱）
- 避開「MySQL 自己的 server_id」和「各 replica 的 server_id」（通常是很小的 1、2、3…）
- 建議用高號段（如 `10001`），幾乎不會撞
- 查已被佔用的號：`SHOW VARIABLES LIKE 'server_id';` 和 `SHOW REPLICAS;`

### 來源該選 primary 還是 replica？

CDC **只讀一台**，不要對所有節點都跑（否則同一筆變更會重複多次）。read replica 是給「應用讀流量」分流用的，不是給 CDC 用的。

- 建議讀**一台 replica**（減輕主庫負擔），該 replica 需開 `log_replica_updates=ON` + GTID + ROW
- 或直接讀主库
- GTID 讓主備切換時能無縫續傳

## 輸出事件格式（JSONL，每行一個變更）

欄位名來自 `information_schema`（非位置索引）：

```json
{"op":"insert","database":"shop","table":"products","timestamp":1735689600,"gtid":"uuid:123","after":{"id":1,"name":"iPhone","price":"39900.00"},"before":null,"sql":null,"pk_columns":["id"],"source_ts":1735689600,"source_file":"mysql-bin.000003","source_pos":1234}
{"op":"update","database":"shop","table":"products","timestamp":1735689601,"gtid":"uuid:124","before":{"id":1,"stock":100},"after":{"id":1,"stock":99},"sql":null,"pk_columns":["id"],...}
{"op":"delete","database":"shop","table":"products","timestamp":1735689602,"gtid":"uuid:125","before":{"id":1,"name":"iPhone"},"after":null,"sql":null,"pk_columns":["id"],...}
{"op":"ddl","database":"shop","table":"","timestamp":1735689603,"gtid":"uuid:126","sql":"ALTER TABLE products ADD COLUMN promo INT",...}
```

- `before`：update 為變更前的列、delete 為被刪的列；insert 為 `null`
- `after`：update/insert 為變更後的列；delete 為 `null`
- `pk_columns`：該表主鍵欄位（sink 用來建 upsert/delete 的 filter）
- 時間欄位輸出為 `"YYYY-MM-DD HH:MM:SS.fff"`（MySQL DATETIME 相容，ClickHouse `DateTime64` 也吃）

## ClickHouse sink 說明

每張表自動建成：

```sql
CREATE TABLE recs.<table> (
  <來源欄位...>,
  _cdc_op   UInt8,        -- 1=insert, 2=update, 3=delete
  _cdc_ts   DateTime64(3),-- 來源 binlog 時間（秒級）
  _cdc_seq  UInt64        -- 單調遞增版本（引擎按 binlog 順序派發）
) ENGINE = ReplacingMergeTree(_cdc_seq)
ORDER BY (<主鍵>);
```

**查詢最新狀態**（自動處理 update + delete）：

```sql
SELECT id, name, price, stock
FROM recs.products FINAL
WHERE _cdc_op != 3;        -- 排除已刪除
```

- `_cdc_seq` 是版本欄位：同一列同一秒內多次變更時，`FINAL` 保證保留**最後一次**變更（而非隨機）。
- 非主鍵欄位都包 `Nullable()`；主鍵欄位不可 Nullable（`ORDER BY` 要求）。
- **無主鍵的表**：`ORDER BY tuple()`，去重只會移除完全重複的列，不會保留最新版本——建議盡量給表加主鍵。

## 架構說明

| 模組 | 檔案 | 職責 |
|---|---|---|
| 配置 | `src/config.rs` | TOML 設定載入（`[[sink]]` 陣列） |
| GTID | `src/gtid.rs` | GTID set 解析/合併/序列化 |
| Checkpoint | `src/checkpoint.rs` | 斷點持久化（原子寫入） |
| Schema | `src/schema.rs` | table_id → (db, table) 映射 + `information_schema` 欄位/主鍵/型別解析 |
| 轉換 | `src/converter.rs` | binlog event → 統一 JSON（含 PK、JSON 欄位字串化） |
| Sink 框架 | `src/sink.rs` | `Sink` trait + file/stdout 實作 + `build_sink` 工廠 |
| Sink: MySQL | `src/sink_mysql.rs` | 批次 `INSERT ... ON DUPLICATE KEY UPDATE` / `DELETE` |
| Sink: MongoDB | `src/sink_mongo.rs` | 按主鍵 upsert（`$set` 全欄位）/ delete |
| Sink: ClickHouse | `src/sink_clickhouse.rs` | 自動 DDL + JSONEachRow 批次寫入 + `_cdc_seq` 版本 |
| 引擎 | `src/engine.rs` | 主循環 + 重連 + 事件分發 + schema 追蹤 |

## 已知限制

1. **DDL 需手動處理**：DDL 事件會送到 file/stdout，但 mongo/clickhouse/mysql sink 會**跳過** DDL。來源 schema 變更（加欄位、改型別）後，目標端需自行調整；ClickHouse 用 `CREATE TABLE IF NOT EXISTS`，不會自動改已存在的表。
2. **無全量快照**：目前只 capture 增量變更；初始全量載入需另外處理（例如先 dump 再啟動 CDC）。
3. **at-least-once**：極端情況下（sink 寫入後、checkpoint 更新前 crash）可能重送少量事件。mongo/mysql sink 用 upsert 冪等；clickhouse 用 `_cdc_seq` 版本去重。
4. **目標 MySQL sink 須 mirror schema**：目標表的欄位/主鍵要與來源一致，否則寫入會失敗。

## 測試

```bash
cargo test        # 單元測試（GTID 解析等）
```

端到端測試見上方「方式 A：Docker」。
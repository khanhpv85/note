***

# PostgreSQL Partitioning – Sổ tay cho `transactions`

## 1. Mục tiêu

- Tối ưu hiệu năng cho bảng `transactions` (append-heavy, query theo thời gian).
- Giữ index nhỏ, dễ vacuum, dễ maintain.
- Hỗ trợ retention/archival rẻ: tách/dropping từng tháng thay vì `DELETE` hàng loạt.
- Vẫn đảm bảo:
    - Global idempotency theo `(reference_id, tx_type)`.
    - Hành vi CRUD của app chỉ cần làm việc với bảng cha `transactions`.


## 2. Thiết kế partition

- Bảng cha:

```sql
CREATE TABLE transactions (
    id                  UUID NOT NULL,
    reference_id        VARCHAR(128) NOT NULL,
    user_id             UUID NOT NULL,
    game_id             VARCHAR(64),
    tx_type             VARCHAR(64) NOT NULL,
    status              VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    amount              NUMERIC(20,8) NOT NULL CHECK (amount > 0),
    currency            VARCHAR(16) NOT NULL,
    account_type        VARCHAR(64),
    metadata            JSONB,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    placed_metadata     JSONB,
    settled_metadata    JSONB,
    bet_amount          NUMERIC(20,8),
    payout_amount       NUMERIC(20,8),
    net_credit_amount   NUMERIC(20,8),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
```

- Partition con theo tháng, tên chuẩn:

```text
transactions_yYYYYmMM
```

- Có một partition `transactions_default` làm catch-all (safety net).
- Lưu ý:
    - PK buộc phải bao gồm partition key (`created_at`).
    - UNIQUE `(reference_id, tx_type)` không thể đặt trên bảng partitioned (vì không chứa partition key), nên chuyển sang bảng riêng `transaction_idempotency`.


## 3. Idempotency toàn cục

Bảng idempotency:

```sql
CREATE TABLE IF NOT EXISTS transaction_idempotency (
    reference_id    VARCHAR(128) NOT NULL,
    tx_type         VARCHAR(64)  NOT NULL,
    transaction_id  UUID         NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (reference_id, tx_type)
);
```

Backfill từ data cũ:

```sql
INSERT INTO transaction_idempotency (reference_id, tx_type, transaction_id, created_at)
SELECT reference_id, tx_type, id, created_at
FROM transactions
ON CONFLICT (reference_id, tx_type) DO NOTHING;
```

Trigger enforce idempotency trên `transactions`:

```sql
CREATE OR REPLACE FUNCTION enforce_transactions_idempotency()
RETURNS TRIGGER AS $$
DECLARE
    v_existing UUID;
BEGIN
    INSERT INTO transaction_idempotency (reference_id, tx_type, transaction_id, created_at)
    VALUES (NEW.reference_id, NEW.tx_type, NEW.id, NEW.created_at)
    ON CONFLICT (reference_id, tx_type) DO NOTHING;

    SELECT transaction_id INTO v_existing
    FROM transaction_idempotency
    WHERE reference_id = NEW.reference_id AND tx_type = NEW.tx_type;

    IF v_existing IS DISTINCT FROM NEW.id THEN
        RAISE EXCEPTION 'duplicate transaction: reference_id=%, tx_type=% already used by transaction %',
            NEW.reference_id, NEW.tx_type, v_existing
            USING ERRCODE = 'unique_violation';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_transactions_idempotency
BEFORE INSERT ON transactions
FOR EACH ROW EXECUTE FUNCTION enforce_transactions_idempotency();
```


## 4. Hàm quản lý partition

Tạo partition cho một tháng:

```sql
CREATE OR REPLACE FUNCTION create_transactions_partition(p_month DATE)
RETURNS void AS $$
DECLARE
    v_start DATE := date_trunc('month', p_month)::date;
    v_end   DATE := (v_start + interval '1 month')::date;
    v_name  TEXT := format('transactions_y%sm%s', to_char(v_start, 'YYYY'), to_char(v_start, 'MM'));
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF transactions FOR VALUES FROM (%L) TO (%L)',
        v_name, v_start, v_end
    );
END;
$$ LANGUAGE plpgsql;
```

Pre-create partition cho tháng hiện tại + N tháng tới:

```sql
CREATE OR REPLACE FUNCTION ensure_transactions_partitions(p_months_ahead INT DEFAULT 3)
RETURNS void AS $$
DECLARE
    v_month DATE := date_trunc('month', NOW())::date;
    i INT;
BEGIN
    FOR i IN 0..p_months_ahead LOOP
        PERFORM create_transactions_partition((v_month + (i || ' months')::interval)::date);
    END LOOP;
END;
$$ LANGUAGE plpgsql;
```

Partition default:

```sql
CREATE TABLE IF NOT EXISTS transactions_default
PARTITION OF transactions DEFAULT;
```

**Rule ops quan trọng**:

- `ensure_transactions_partitions(...)` phải chạy **trước** khi có rows của tháng mới rơi vào `transactions_default`.
- Nếu đã có rows tháng mới trong `DEFAULT` thì việc tạo partition cho tháng đó sẽ fail cho đến khi rows được move ra.

Ví dụ job hàng tháng (cron / pg_cron):

```sql
SELECT ensure_transactions_partitions(3);
```


## 5. Migration dữ liệu từ bảng cũ

Giả sử bảng cũ là `transactions_legacy`:

```sql
INSERT INTO transactions (
    id, reference_id, user_id, game_id, tx_type, status,
    amount, currency, account_type, metadata, created_at, updated_at,
    placed_metadata, settled_metadata, bet_amount, payout_amount, net_credit_amount
)
SELECT
    id, reference_id, user_id, game_id, tx_type, status,
    amount, currency, account_type, metadata, created_at, updated_at,
    placed_metadata, settled_metadata, bet_amount, payout_amount, net_credit_amount
FROM transactions_legacy;
```

Sau khi validate xong:

```sql
DROP TABLE transactions_legacy;
```


## 6. Indexes chung cho partitioned table

Tạo trên bảng cha, Postgres sẽ tạo tương ứng cho các partition:

```sql
-- Idempotency / reconciliation lookups
CREATE INDEX IF NOT EXISTS idx_transactions_reference_type
ON transactions (reference_id, tx_type);

-- Single-column filters / joins
CREATE INDEX IF NOT EXISTS idx_transactions_user   ON transactions (user_id);
CREATE INDEX IF NOT EXISTS idx_transactions_game   ON transactions (game_id) WHERE game_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_transactions_type   ON transactions (tx_type);
CREATE INDEX IF NOT EXISTS idx_transactions_status ON transactions (status);

-- Pagination / time-based queries
CREATE INDEX IF NOT EXISTS idx_transactions_created_at
ON transactions (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_transactions_user_created
ON transactions (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_transactions_game_created
ON transactions (game_id, created_at DESC) WHERE game_id IS NOT NULL;
```

Trigger cập nhật `updated_at` (nếu đã có sẵn function `set_timestamp_updated`):

```sql
CREATE TRIGGER trg_transactions_set_timestamp
BEFORE UPDATE ON transactions
FOR EACH ROW EXECUTE FUNCTION set_timestamp_updated();
```


## 7. Cách app / client sử dụng

- App **chỉ** thao tác với bảng cha `transactions`:
    - `INSERT INTO transactions ...`
    - `SELECT ... FROM transactions ...`
    - `UPDATE transactions SET ...`
    - `DELETE FROM transactions WHERE ...`
- Postgres tự:
    - Route row tới đúng partition con theo `created_at`.
    - Đọc dữ liệu từ các partition phù hợp khi query.
- Thao tác trực tiếp trên bảng con (`transactions_y2026m01`, ...) chỉ dành cho:
    - Ops / DBA (retention, archive, debug).
    - Scripts đặc biệt (ví dụ move data, kiểm tra một range cụ thể).


## 8. Retention \& DETACH

### Chiến lược gợi ý

- Giữ online trong `transactions`: K tháng gần nhất (ví dụ 12 hoặc 24 tháng).
- Hàng tháng:

1. Chạy `ensure_transactions_partitions(...)` để tạo các tháng mới.
2. Xác định partition quá cũ hơn K tháng → DETACH + archive / DROP.


### Câu lệnh mẫu

DETACH 1 partition:

```sql
ALTER TABLE transactions
DETACH PARTITION transactions_y2024m01;
```

Sau khi backup xong, nếu muốn xóa khỏi DB chính:

```sql
DROP TABLE transactions_y2024m01;
```

Lưu ý:

- Sau `DETACH`, dữ liệu tháng đó không còn xuất hiện trong `SELECT * FROM transactions`.
- Nếu vẫn cần query audit trên tháng đã DETACH, phải query trực tiếp bảng đó hoặc chuyển sang hệ thống lưu trữ khác.


## 9. Một số câu lệnh phổ biến

### Kiểm tra danh sách partition

```sql
SELECT
    inhrelid::regclass AS partition_name
FROM pg_inherits
WHERE inhparent = 'transactions'::regclass
ORDER BY partition_name;
```


### Kiểm tra row count mỗi partition

```sql
SELECT
    inhrelid::regclass AS partition_name,
    pg_catalog.pg_relation_size(inhrelid) AS size_bytes,
    reltuples::BIGINT AS estimated_rows
FROM pg_inherits
JOIN pg_class c ON c.oid = inhrelid
WHERE inhparent = 'transactions'::regclass
ORDER BY partition_name;
```


### Tạo partition cho một tháng cụ thể (dev/test)

```sql
SELECT create_transactions_partition('2026-01-01'::date);
```


### Kiểm tra row count toàn bảng vs từng partition

```sql
SELECT COUNT(*) FROM transactions;

SELECT COUNT(*) FROM transactions_y2026m01;
SELECT COUNT(*) FROM transactions_y2026m02;
-- ...
```

(Dùng để sanity-check: tổng từng partition + default ~ bằng COUNT(*) trên bảng cha.)

***

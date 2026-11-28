MERGE INTO silver.transactions AS t
USING bronze.transactions_incremental AS s
ON t.txn_id = s.txn_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN
  UPDATE SET t.amount = s.amount, t.status = s.status, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (txn_id, amount, status, updated_at)
  VALUES (s.txn_id, s.amount, s.status, s.updated_at);

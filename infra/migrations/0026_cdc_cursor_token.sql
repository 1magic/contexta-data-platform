-- CDC 冷链路游标：landing 文件 key 等非时间类游标 token。
-- 与 cursor_updated_at / cursor_id 并存：pull 类源继续用时间双游标，CDC 源用 token。
ALTER TABLE ops.ingest_state ADD COLUMN IF NOT EXISTS cursor_token text;

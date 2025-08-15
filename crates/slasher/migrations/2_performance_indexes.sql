-- Slasher性能优化索引

-- 过期时间索引 - 优化get_expired_orders查询
CREATE INDEX IF NOT EXISTS idx_orders_expires_at ON orders(expires_at);

-- 锁定过期时间索引
CREATE INDEX IF NOT EXISTS idx_orders_lock_expires_at ON orders(lock_expires_at);

-- 复合索引 - 同时基于expires_at和lock_expires_at的查询
CREATE INDEX IF NOT EXISTS idx_orders_expires_composite ON orders(expires_at, lock_expires_at);

-- 最后区块索引
CREATE INDEX IF NOT EXISTS idx_last_block_id ON last_block(id);
-- 性能优化索引迁移
-- 这些索引专门针对UPDATE操作中的WHERE子句优化

-- 主要查询索引 - 基于status字段的查询
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(json_extract(data, '$.status'));

-- 过期时间索引 - 用于get_expired_committed_orders
CREATE INDEX IF NOT EXISTS idx_orders_expire_timestamp ON orders(json_extract(data, '$.expire_timestamp'));

-- 复合索引 - status和expire_timestamp的组合查询
CREATE INDEX IF NOT EXISTS idx_orders_status_expire ON orders(
    json_extract(data, '$.status'), 
    json_extract(data, '$.expire_timestamp')
);

-- 证明ID索引 - 用于proof_id相关查询
CREATE INDEX IF NOT EXISTS idx_orders_proof_id ON orders(json_extract(data, '$.proof_id'));

-- 批次状态索引
CREATE INDEX IF NOT EXISTS idx_batches_status ON batches(json_extract(data, '$.status'));

-- 聚合状态索引 - 用于get_aggregation_proofs和get_groth16_proofs
CREATE INDEX IF NOT EXISTS idx_orders_agg_status ON orders(json_extract(data, '$.status')) 
WHERE json_extract(data, '$.status') IN ('PendingAgg', 'Aggregating', 'SkipAggregation');

-- 更新时间索引 - 用于时间相关查询
CREATE INDEX IF NOT EXISTS idx_orders_updated_at ON orders(json_extract(data, '$.updated_at'));

-- 主键覆盖索引 - 优化ID查找
CREATE INDEX IF NOT EXISTS idx_orders_id_covering ON orders(id) 
INCLUDE (data);
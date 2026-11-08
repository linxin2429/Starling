-- 回退 pkg/mq 的基础设施表（仅限本地与测试环境，生产只前滚，PG-50）。
DROP TABLE IF EXISTS mq_inbox;
DROP TABLE IF EXISTS mq_outbox;

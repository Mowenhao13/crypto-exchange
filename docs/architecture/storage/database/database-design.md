## 数据库使用准则

1. 数据库不在撮合的主路径上。撮合核心产生成交回报（Trade Events）后，通过异步队列（如 Go Channel、Kafka 或内存 RingBuffer）批量写入数据库

2. 核心撮合引擎不用GORM，外围业务和异步清算层可能会用 GORM

3. 异步清算与账单持久化层通常不用gorm，改用原生 SQL 或轻量级 SQL Builder（如 sqlx）清算服务通常会将成百上千条成交记录进行批量插入（Batch Insert）

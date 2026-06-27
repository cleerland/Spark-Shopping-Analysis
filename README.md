# Spark-Shopping-Analysis
Analysis of Website Users' Shopping Behavior Based on Spark
运行命令：
spark-submit \
--class com.bigdata.shop.UserBehaviorAnalysis \
--master yarn \
--deploy-mode client \
--driver-memory 1G \
--num-executors 3 \
--executor-cores 2 \
--executor-memory 1G \
--conf spark.sql.adaptive.enabled=true \
--conf spark.sql.adaptive.coalescePartitions.enabled=true \
--conf spark.sql.adaptive.advisoryPartitionSizeInBytes=128m \
--conf spark.sql.shuffle.partitions=30 \
--conf spark.shuffle.compress=true \
--conf spark.speculation=true \
--conf spark.storage.memoryFraction=0.3 \
--conf spark.shuffle.memoryFraction=0.5 \
--conf spark.yarn.executor.memoryOverhead=256 \
/home/UserBehaviorAnalysis-1.0-SNAPSHOT.jar


核心参数说明：
•	--num-executors 3：每个节点启动 1 个 Executor，充分利用 3 台节点的全部算力
•	--executor-memory 1G：单 Executor 分配 1G 堆内存，搭配 256M 堆外内存，适配 2G 物理节点
•	spark.sql.shuffle.partitions=30：调整 Shuffle 分区数，适配集群算力，减少小任务调度开销
•	spark.yarn.executor.memoryOverhead=256：配置堆外内存，避免 YARN 因内存超限杀死容器

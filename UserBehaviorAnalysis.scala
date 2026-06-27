package com.bigdata.shop

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object UserBehaviorAnalysis {
  def main(args: Array[String]): Unit = {
    // 1. 创建SparkSession，开启自适应执行优化
    val spark = SparkSession.builder()
      .appName("UserBehaviorAnalysis")
      .master("yarn")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    import spark.implicits._

    // 2. 读取HDFS原始CSV，手动定义schema避免自动推断性能损耗
    val rawDF = spark.read
      .option("header", "false")
      .option("sep", ",")
      .schema("user_id LONG, item_id LONG, category_id LONG, behavior_type STRING, timestamp LONG")
      .csv("hdfs://master:9820/user/spark/shop_raw/UserBehavior.csv")

    // 3. 数据预处理：过滤前置，减少后续计算的数据量
    val cleanDF = rawDF
      .na.drop() // 丢弃含空值的无效行
      // 先过滤合法时间范围（数据集标准区间：2017-11-25 ~ 2017-12-03）
      .filter($"timestamp".between(1511539200L, 1512230400L))
      // 过滤合法行为类型
      .filter($"behavior_type".isin("pv", "fav", "cart", "buy"))
      // 最后再做时间字段转换，减少无效计算
      .withColumn("date", from_unixtime($"timestamp", "yyyy-MM-dd"))
      .withColumn("hour", from_unixtime($"timestamp", "HH"))
      .withColumn("weekday", date_format(to_date($"date"), "E"))

    // 4. 序列化缓存清洗后数据，内存不足自动溢写磁盘，4个分析模块复用
    cleanDF.persist(StorageLevel.MEMORY_AND_DISK_SER)
    cleanDF.count() // 主动触发缓存，避免后续每个SQL都重复计算清洗逻辑

    // 注册临时视图供SQL查询
    cleanDF.createOrReplaceTempView("user_behavior")

    // ---------------------- 5. 四大分析模块 ----------------------

    // 模块1：每日PV、UV流量统计
    val pvUvDF = spark.sql(
      """
        |SELECT
        |    date,
        |    COUNT(*) AS pv,
        |    COUNT(DISTINCT user_id) AS uv
        |FROM user_behavior
        |GROUP BY date
        |ORDER BY date
      """.stripMargin
    )
    pvUvDF.write
      .mode("overwrite")
      .option("header", "true")
      .csv("hdfs://master:9820/user/spark/shop_result/pv_uv/")

    // 模块2：用户行为转化漏斗
    val funnelDF = spark.sql(
      """
        |SELECT
        |    behavior_type,
        |    COUNT(*) AS behavior_count,
        |    COUNT(DISTINCT user_id) AS user_count
        |FROM user_behavior
        |GROUP BY behavior_type
      """.stripMargin
    )
    funnelDF.write
      .mode("overwrite")
      .option("header", "true")
      .csv("hdfs://master:9820/user/spark/shop_result/funnel/")

    // 模块3：热销商品Top10
    val hotItemDF = spark.sql(
      """
        |SELECT
        |    item_id,
        |    COUNT(*) AS buy_count
        |FROM user_behavior
        |WHERE behavior_type = 'buy'
        |GROUP BY item_id
        |ORDER BY buy_count DESC
        |LIMIT 10
      """.stripMargin
    )
    hotItemDF.write
      .mode("overwrite")
      .option("header", "true")
      .csv("hdfs://master:9820/user/spark/shop_result/hot_item/")

    // 模块4：24小时用户活跃分布
    val hourActiveDF = spark.sql(
      """
        |SELECT
        |    hour,
        |    COUNT(*) AS behavior_count,
        |    COUNT(DISTINCT user_id) AS active_user
        |FROM user_behavior
        |GROUP BY hour
        |ORDER BY hour
      """.stripMargin
    )
    hourActiveDF.write
      .mode("overwrite")
      .option("header", "true")
      .csv("hdfs://master:9820/user/spark/shop_result/hour_active/")

    // 任务完成打印验证
    val totalCount = cleanDF.count()
    println(s"===== 任务运行完成 =====")
    println(s"清洗后有效数据总条数：$totalCount")

    // 释放资源
    cleanDF.unpersist()
    spark.stop()
  }
}

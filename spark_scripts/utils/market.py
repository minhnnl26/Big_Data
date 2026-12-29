from pyspark.sql import functions as F


def valid_trades(df):
    return (
        df.withColumn("trade_time_ms", F.coalesce("trade_time", "timestamp"))
        .withColumn("event_time", F.timestamp_millis("trade_time_ms"))
        .filter(
            F.col("symbol").rlike("^[A-Z0-9]{1,20}$")
            & (F.col("price") > 0) & (F.col("price") < float("inf"))
            & (F.col("volume") > 0) & (F.col("volume") < float("inf"))
            & (F.col("trade_time_ms") > 0)
            & (F.col("event_time") <= F.current_timestamp() + F.expr("INTERVAL 1 MINUTE"))
        )
    )


def trade_order():
    return F.struct("trade_time_ms", F.coalesce("trade_id", F.lit(-1)), "price", "volume")


def ohlcv_aggregates():
    return (
        F.min_by("price", trade_order()).alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.max_by("price", trade_order()).alias("close"),
        F.sum("volume").alias("volume"),
        F.count("*").alias("trade_count"),
        F.avg("price").alias("avg_price"),
    )


def realtime_candles(trades):
    # A Binance trade's time, price and quantity are immutable. Excluding
    # delivery metadata makes replayed IDs collapse within the window state.
    windows = trades.groupBy("symbol", F.window("event_time", "1 minute")).agg(
        F.collect_set(trade_order()).alias("trades")
    )
    return (
        windows.withColumn("ordered", F.array_sort("trades"))
        .withColumn("prices", F.transform("ordered", lambda trade: trade["price"]))
        .select(
            "symbol",
            F.unix_millis("window.start").alias("point_time_ms"),
            F.element_at("prices", 1).alias("open"),
            F.array_max("prices").alias("high"),
            F.array_min("prices").alias("low"),
            F.element_at("prices", -1).alias("close"),
            F.aggregate("ordered", F.lit(0.0), lambda total, trade: total + trade["volume"]).alias("volume"),
            F.size("ordered").alias("trade_count"),
            (F.aggregate("prices", F.lit(0.0), lambda total, price: total + price) / F.size("prices")).alias("avg_price"),
        )
    )

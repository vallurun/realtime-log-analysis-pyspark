import argparse
from pyspark.sql import SparkSession, functions as F, types as T
from utils import mean_std, zscore

def main(input_path: str, output_path: str, z_thresh: float):
    spark = (
        SparkSession.builder
        .appName("log-anomaly-detection")
        .getOrCreate()
    )
    df = spark.read.json(input_path, multiLine=False)
    df = df.withColumn("ts", F.to_timestamp("ts"))

    # Windowed stats per service
    w = (F.window("ts", "5 minutes").alias("win"), F.col("svc").alias("svc"))
    grouped = df.groupBy(*w).agg(
        F.collect_list("latency_ms").alias("latencies"),
        F.count(F.lit(1)).alias("count"),
        F.sum(F.when(F.col("status") >= 500, 1).otherwise(0)).alias("errors")
    )
    # Compute mean & std in Python UDF for simplicity
    mean_std_udf = F.udf(lambda xs: mean_std(xs), T.StructType([
        T.StructField("mu", T.DoubleType()),
        T.StructField("sigma", T.DoubleType())
    ]))

    stats = grouped.withColumn("stats", mean_std_udf(F.col("latencies")))                        .withColumn("mu", F.col("stats.mu"))                        .withColumn("sigma", F.col("stats.sigma"))                        .drop("stats")

    # Join back and compute z-score per record
    joined = df.join(stats, on=[F.window("ts", "5 minutes"), "svc"], how="left")
    zscore_udf = F.udf(lambda x, mu, s: zscore(float(x), float(mu or 0.0), float(s or 0.0)), T.DoubleType())
    out = joined.withColumn("z_latency", zscore_udf("latency_ms", "mu", "sigma"))                     .withColumn("is_anomaly", (F.abs("z_latency") > F.lit(z_thresh)) | (F.col("status") >= 500))

    out.select("ts","svc","status","latency_ms","mu","sigma","z_latency","is_anomaly")            .orderBy("ts")            .coalesce(1)            .write.mode("overwrite").json(output_path)

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="data/logs_sample.jsonl")
    p.add_argument("--output", default="output/anomalies")
    p.add_argument("--z", type=float, default=3.0, help="z-score threshold")
    args = p.parse_args()
    main(args.input, args.output, args.z)
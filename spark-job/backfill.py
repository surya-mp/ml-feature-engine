"""spark-submit backfill.py ENGINE_URL MATERIALIZATION_ID SOURCE_JSONL"""
import json
import sys
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, functions as F


def api(url, body=None):
    request = Request(url, data=None if body is None else json.dumps(body).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=30) as response:
        data = response.read()
        return json.loads(data) if data else None


def run(engine, job_id, path):
    from datetime import timezone
    job_url = engine + "/v1/materializations/" + job_id
    job = api(job_url)
    if not job["backfill"] or job["status"] != "SUBMITTED":
        raise ValueError("Expected an active backfill")
    nodes = api(engine + "/v1/plans/logical", job["features"])["nodes"]
    spark = SparkSession.builder.appName("feature-backfill-" + job_id).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        events = spark.read.json(path).dropDuplicates(["eventId"]).withColumn("ts", F.to_timestamp("eventTimestamp"))
        for node in nodes:
            expr = node["expression"]
            if node["feature"] not in job["features"]:
                raise ValueError("Submit dependent features as part of the materialization")
            source = events.where((F.col("entity") == node["entity"]) & F.col("source").isin(node["sources"]))
            anchors = (source.where((F.col("ts") >= F.to_timestamp(F.lit(job["start"]))) &
                                    (F.col("ts") < F.to_timestamp(F.lit(job["end"]))))
                       .select("entityId", "ts").distinct().alias("a"))
            history = source.alias("h")
            cond = (F.col("a.entityId") == F.col("h.entityId")) & (F.col("h.ts") <= F.col("a.ts"))
            if expr["window"]:
                # The shared Java DSL serializes its duration in ISO-8601 form.
                millis = spark._jvm.java.time.Duration.parse(expr["window"]).toMillis()
                cond &= F.unix_millis("h.ts") >= F.unix_millis("a.ts") - millis
            value = F.col("h.values").getField(expr["field"])
            functions = {"COUNT": F.count, "COUNT_DISTINCT": F.count_distinct,
                         "SUM": lambda v: F.coalesce(F.sum(v), F.lit(0)),
                         "AVG": F.avg, "MIN": F.min, "MAX": F.max,
                         "LAST_VALUE": lambda v: F.max_by(v, F.when(v.isNotNull(), F.struct("h.ts","h.eventId")))}
            rows = (anchors.join(history, cond).groupBy("a.entityId", "a.ts")
                    .agg(functions[expr["operation"]](value).alias("value")))
            for row in rows.toLocalIterator():
                api(job_url + "/results", {"feature": node["feature"], "version": node["version"],
                    "entityId": row.entityId, "eventTimestamp": row.ts.replace(tzinfo=timezone.utc).isoformat(),
                    "value": row.value})
        api(job_url + "/complete", {})
    finally:
        spark.stop()


if __name__ == "__main__":
    run(*sys.argv[1:])

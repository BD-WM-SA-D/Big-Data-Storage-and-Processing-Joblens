"""GraphFrames (kỹ năng Spark nhóm 6 của IT4931): đồ thị tuyển dụng chung giữa các tỉnh.

Câu hỏi: tỉnh nào là "đầu mối" của các công ty tuyển dụng nhiều nơi, và các tỉnh tụ thành cụm thị trường nào?

- Đỉnh: 34 tỉnh/thành (dbt/seeds/locations_2025.csv) – mã, tên, vùng.
- Cạnh: hai tỉnh nối với nhau khi có công ty đăng tin ở cả hai; trọng số = số công ty chung (`shared_companies`).
  Lấy từ `silver.job_postings` (company_key + location_codes, bỏ tin synthetic). Giữ cạnh có ≥ `--min-shared` công ty
  để bỏ nối ngẫu nhiên; mỗi cặp ghi hai chiều (đồ thị vô hướng biểu diễn bằng cạnh có hướng của GraphFrames).

Thuật toán (GraphFrames 0.11.0 cho Spark 4.1):
  degrees            – số tỉnh nối trực tiếp
  pageRank           – tỉnh đầu mối (nhiều tỉnh quan trọng cùng nối tới)
  connectedComponents (GraphX) – các nhóm tỉnh liên thông ở ngưỡng đã chọn
  labelPropagation   – cộng đồng (cụm thị trường)
  triangleCount      – độ "đan xen" quanh mỗi tỉnh
  motif find         – cặp tỉnh khác vùng nối mạnh: (a)-[e]->(b), a.region ≠ b.region

Phạm vi (docs/phoi-hop-web-mining.md mục 6): đồ thị trên dữ liệu của BD (tin – tỉnh – công ty). Đồ thị **kỹ năng**
là bài WM6 của Web Mining – job này không làm.

Ghi: MongoDB `analytics_graph_provinces` (34 đỉnh + chỉ số), `analytics_graph_cross_region` (top cạnh khác vùng),
`graph_runs` (tóm tắt mỗi lần chạy). Chạy tay ở chế độ local (đồ thị nhỏ, phần nặng là đọc silver):

  EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh graph_provinces [--min-shared 20]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger("graph_provinces")

MIN_SHARED = 20
CROSS_REGION_TOP = 20


def company_locations(silver: DataFrame) -> DataFrame:
    """(company_key, location_code) phân biệt, bỏ tin synthetic và tin thiếu công ty/tỉnh."""
    return (
        silver.filter(
            (F.col("source") != "synthetic") & F.col("company_key").isNotNull()
        )
        .select("company_key", F.explode_outer("location_codes").alias("location_code"))
        .filter(F.col("location_code").isNotNull())
        .distinct()
    )


def province_edges(pairs: DataFrame, min_shared: int = MIN_SHARED) -> DataFrame:
    """Cạnh hai chiều (src, dst, shared_companies) giữa hai tỉnh có ≥ min_shared công ty chung."""
    a, b = pairs.alias("a"), pairs.alias("b")
    undirected = (
        a.join(b, F.col("a.company_key") == F.col("b.company_key"))
        .filter(F.col("a.location_code") < F.col("b.location_code"))
        .groupBy(
            F.col("a.location_code").alias("src"), F.col("b.location_code").alias("dst")
        )
        .agg(F.countDistinct(F.col("a.company_key")).alias("shared_companies"))
        .filter(F.col("shared_companies") >= min_shared)
    )
    reverse = undirected.select(
        F.col("dst").alias("src"), F.col("src").alias("dst"), "shared_companies"
    )
    return undirected.unionByName(reverse)


def province_vertices(dim: DataFrame, pairs: DataFrame) -> DataFrame:
    """34 tỉnh (id = mã tỉnh) kèm số công ty tuyển ở tỉnh đó – tỉnh không có cạnh vẫn là đỉnh."""
    companies = pairs.groupBy("location_code").agg(F.count("*").alias("companies"))
    return dim.join(companies, "location_code", "left").select(
        F.col("location_code").alias("id"),
        "name",
        "region",
        F.coalesce("companies", F.lit(0)).alias("companies"),
    )


def analyze(vertices: DataFrame, edges: DataFrame, top: int = CROSS_REGION_TOP):
    """Chạy các thuật toán GraphFrames. Trả về (bảng đỉnh + chỉ số, top cạnh khác vùng, thời gian, lỗi).

    Mỗi thuật toán chạy độc lập: một thuật toán lỗi (ví dụ thiếu thư viện phụ trong JAR) chỉ làm thiếu cột đó, ghi
    vào `failed`, các kết quả khác vẫn được lưu."""
    from graphframes import GraphFrame
    from pyspark import StorageLevel

    g = GraphFrame(vertices, edges).cache()
    seconds: dict[str, float] = {}
    failed: dict[str, str] = {}

    def timed(name, fn):
        t0 = time.monotonic()
        try:
            out = fn().cache()
            out.count()  # action: đo đúng lúc tính
        except Exception as e:  # noqa: BLE001 – một thuật toán lỗi không làm hỏng cả job
            failed[name] = f"{type(e).__name__}: {str(e).splitlines()[0][:300]}"
            log.warning("bước %s lỗi: %s", name, failed[name])
            return None
        seconds[name] = round(time.monotonic() - t0, 2)
        log.info("bước %s: %.2f s", name, seconds[name])
        return out

    # mỗi cặp tỉnh lưu hai chiều → g.degrees đếm đôi; outDegrees = số tỉnh nối trực tiếp (lượt 16/12 in 64 cho
    # TP.HCM trong khi chỉ có 33 tỉnh khác)
    degrees = timed(
        "degrees", lambda: g.outDegrees.select("id", F.col("outDegree").alias("degree"))
    )
    pagerank = timed(
        "pagerank",
        lambda: g.pageRank(resetProbability=0.15, maxIter=10).vertices.select(
            "id", F.round("pagerank", 4).alias("pagerank")
        ),
    )
    components = timed(
        "connected_components",
        lambda: g.connectedComponents(algorithm="graphx").select("id", "component"),
    )
    communities = timed(
        "label_propagation",
        lambda: g.labelPropagation(maxIter=5).select(
            "id", F.col("label").alias("community")
        ),
    )
    triangles = timed(
        "triangle_count",
        lambda: g.triangleCount(storage_level=StorageLevel.MEMORY_AND_DISK).select(
            "id", F.col("count").alias("triangles")
        ),
    )
    cross = timed(
        "motif_cross_region",
        lambda: g.find("(a)-[e]->(b)")
        .filter(
            (F.col("a.region") != F.col("b.region")) & (F.col("a.id") < F.col("b.id"))
        )
        .select(
            F.col("a.name").alias("from_name"),
            F.col("a.region").alias("from_region"),
            F.col("b.name").alias("to_name"),
            F.col("b.region").alias("to_region"),
            F.col("e.shared_companies").alias("shared_companies"),
        )
        .orderBy(F.desc("shared_companies"))
        .limit(top),
    )
    table = vertices
    for part in (degrees, pagerank, components, communities, triangles):
        if part is not None:
            table = table.join(part, "id", "left")
    for col, default in (("degree", 0), ("pagerank", None), ("component", None), ("community", None),
                         ("triangles", 0)):  # fmt: skip
        if col not in table.columns:
            table = table.withColumn(col, F.lit(default))
    table = table.select(
        F.col("id").alias("location_code"),
        "name",
        "region",
        "companies",
        F.coalesce("degree", F.lit(0)).alias("degree"),
        "pagerank",
        "component",
        "community",
        F.coalesce("triangles", F.lit(0)).alias("triangles"),
    ).orderBy(F.desc_nulls_last("pagerank"), F.desc("companies"))
    return table, cross, seconds, failed


def summarize(table_rows: list[dict], n_edges: int, min_shared: int) -> dict:
    """Tóm tắt từ bảng đỉnh đã collect (thuần Python – kiểm thử được không cần GraphFrames)."""
    connected = [r for r in table_rows if r["degree"]]
    n = len(connected)
    return {
        # mật độ = số cạnh / số cạnh tối đa giữa các đỉnh có nối; gần 1 → gần như ai cũng nối với ai
        "density": round((n_edges // 2) / (n * (n - 1) / 2), 3) if n > 1 else 0.0,
        "min_shared": min_shared,
        "vertices": len(table_rows),
        "connected_vertices": len(connected),
        "undirected_edges": n_edges // 2,
        "components": len({r["component"] for r in connected}),
        "communities": len({r["community"] for r in connected}),
        "top_pagerank": [(r["name"], r["pagerank"]) for r in table_rows[:5]],
    }


def write_mongo(
    url: str, outputs: dict[str, list[dict]], summary: dict, now: datetime
) -> None:
    from pymongo import MongoClient

    db = MongoClient(url, tz_aware=True).get_default_database("joblens")
    for name, docs in outputs.items():
        coll = db[f"analytics_{name}"]
        coll.delete_many({})  # ghi đè: kết quả nhỏ, tính lại từ silver
        if docs:
            coll.insert_many([{**d, "run_at": now} for d in docs])
        log.info("MongoDB analytics_%s: %s document", name, len(docs))
    db["graph_runs"].insert_one(
        json.loads(json.dumps({"run_at": now.isoformat(), **summary}, default=str))
    )


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        description="GraphFrames: đồ thị tuyển dụng chung giữa các tỉnh"
    )
    p.add_argument(
        "--min-shared",
        type=int,
        default=MIN_SHARED,
        help="số công ty chung tối thiểu để có cạnh",
    )
    p.add_argument("--no-mongo", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    import analytics_spark
    import bronze_jobs

    spark: SparkSession = bronze_jobs.build_session("graph-provinces")
    # connectedComponents/labelPropagation của GraphFrames có thể cần thư mục checkpoint; job chạy local mode
    spark.sparkContext.setCheckpointDir("/tmp/graphframes-checkpoint")
    silver = spark.table(f"{bronze_jobs.CATALOG}.silver.job_postings")
    pairs = company_locations(silver).cache()
    edges = province_edges(pairs, args.min_shared).cache()
    vertices = province_vertices(analytics_spark.dim_locations(spark), pairs)
    n_edges = edges.count()
    log.info("đồ thị: %s cặp (công ty, tỉnh), %s cạnh có hướng (≥ %s công ty chung)", pairs.count(), n_edges,
             args.min_shared)  # fmt: skip

    table, cross, seconds, failed = analyze(vertices, edges)
    rows = [r.asDict() for r in table.collect()]
    cross_rows = [r.asDict() for r in cross.collect()] if cross is not None else []
    summary = {
        **summarize(rows, n_edges, args.min_shared),
        "step_seconds": seconds,
        "failed": failed,
    }
    log.info("Tóm tắt: %s", json.dumps(summary, ensure_ascii=False))
    log.info("Tỉnh theo PageRank:\n%s", "\n".join(
        f"| {r['name']} | {r['region']} | {r['companies']} | {r['degree']} | {r['pagerank']} | {r['community']} "
        f"| {r['triangles']} |" for r in rows))  # fmt: skip
    log.info("Cặp tỉnh khác vùng nối mạnh nhất:\n%s", "\n".join(
        f"| {r['from_name']} ({r['from_region']}) | {r['to_name']} ({r['to_region']}) | {r['shared_companies']} |"
        for r in cross_rows))  # fmt: skip
    if not args.no_mongo:
        now = datetime.now(timezone.utc)
        write_mongo(
            os.environ["JOBLENS_MONGO_URL"],
            {"graph_provinces": rows, "graph_cross_region": cross_rows},
            summary,
            now,
        )


if __name__ == "__main__":
    main()

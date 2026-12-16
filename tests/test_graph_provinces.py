"""Kiểm thử job GraphFrames (spark-jobs/graph_provinces.py): phần dựng đỉnh/cạnh bằng Spark thuần và phần tóm tắt.
Thuật toán đồ thị cần JAR GraphFrames (có trong image spark-jobs) – môi trường kiểm thử không có thì bỏ qua."""

from __future__ import annotations

import pytest

import graph_provinces as G


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .appName("test-graph-provinces")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


@pytest.fixture(scope="module")
def silver(spark):
    rows = [
        # công ty c1 tuyển ở Hà Nội (01) và TP.HCM (79), c2 cũng vậy → cạnh 01–79 có 2 công ty chung
        ("c1", "crawl", ["01"]),
        ("c1", "crawl", ["79", "01"]),
        ("c2", "crawl", ["01", "79"]),
        # c3 ở Hà Nội và Đà Nẵng (48) → cạnh 01–48 chỉ 1 công ty
        ("c3", "crawl", ["01"]),
        ("c3", "crawl", ["48"]),
        # tin synthetic, thiếu công ty, thiếu tỉnh – bị bỏ
        ("c9", "synthetic", ["01", "48"]),
        (None, "crawl", ["01", "48"]),
        ("c4", "crawl", None),
    ]
    return spark.createDataFrame(
        rows, "company_key string, source string, location_codes array<string>"
    )


def test_company_locations_distinct_and_filtered(silver):
    pairs = {
        (r.company_key, r.location_code) for r in G.company_locations(silver).collect()
    }
    assert pairs == {
        ("c1", "01"),
        ("c1", "79"),
        ("c2", "01"),
        ("c2", "79"),
        ("c3", "01"),
        ("c3", "48"),
    }


def test_province_edges_threshold_and_both_directions(silver):
    pairs = G.company_locations(silver)
    edges = {
        (r.src, r.dst, r.shared_companies)
        for r in G.province_edges(pairs, min_shared=2).collect()
    }
    assert edges == {("01", "79", 2), ("79", "01", 2)}  # 01–48 chỉ 1 công ty → bị loại
    edges1 = {(r.src, r.dst) for r in G.province_edges(pairs, min_shared=1).collect()}
    assert edges1 == {("01", "79"), ("79", "01"), ("01", "48"), ("48", "01")}


def test_province_vertices_keeps_all_provinces(spark, silver):
    import analytics_spark

    dim = analytics_spark.dim_locations(spark)
    v = {
        r.id: r for r in G.province_vertices(dim, G.company_locations(silver)).collect()
    }
    assert len(v) == dim.count() == 34
    assert v["01"].companies == 3 and v["79"].companies == 2 and v["48"].companies == 1
    assert (
        min(r.companies for r in v.values()) == 0
    )  # tỉnh không có công ty vẫn là đỉnh


def test_summarize_counts_connected_parts():
    rows = [
        {
            "name": "Hà Nội",
            "degree": 2,
            "pagerank": 1.5,
            "component": "a",
            "community": 1,
        },
        {
            "name": "TP.HCM",
            "degree": 1,
            "pagerank": 0.9,
            "component": "a",
            "community": 1,
        },
        {
            "name": "Đà Nẵng",
            "degree": 1,
            "pagerank": 0.6,
            "component": "a",
            "community": 2,
        },
        {
            "name": "Lai Châu",
            "degree": 0,
            "pagerank": 0.15,
            "component": "z",
            "community": 9,
        },
    ]
    s = G.summarize(rows, n_edges=4, min_shared=20)
    assert (
        s["vertices"] == 4
        and s["connected_vertices"] == 3
        and s["undirected_edges"] == 2
    )
    assert s["components"] == 1 and s["communities"] == 2  # đỉnh cô lập không tính
    assert s["top_pagerank"][0] == ("Hà Nội", 1.5)
    assert s["density"] == round(2 / 3, 3)  # 2 cạnh / 3 cạnh tối đa giữa 3 đỉnh có nối


def test_analyze_runs_when_graphframes_jar_available(spark, silver):
    pytest.importorskip("graphframes")
    try:  # có JAR trong classpath không
        spark.sparkContext._jvm.java.lang.Class.forName("org.graphframes.GraphFrame")
    except Exception:  # noqa: BLE001
        pytest.skip("không có JAR GraphFrames (chỉ có trong image spark-jobs)")
    import analytics_spark

    pairs = G.company_locations(silver)
    table, cross, _, failed = G.analyze(
        G.province_vertices(analytics_spark.dim_locations(spark), pairs),
        G.province_edges(pairs, 1),
    )
    assert not failed
    assert table.count() == 34

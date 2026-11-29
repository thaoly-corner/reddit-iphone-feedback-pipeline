"""End-to-end tests for extended Post metadata and Comment analytics (Bronze -> Silver -> Gold -> Serving)."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd
from sqlalchemy import text

from config.gold_marts import ALL_GOLD_MART_NAMES
from config.pipeline_config import (
    DatabaseConfig,
    DomainTaxonomyConfig,
    PipelineExecutionConfig,
    StorageConfig,
)
from ingestion.historical import run_historical_ingestion as runner
from ingestion.historical.extract.bronze_zst_ingestor import build_bronze_parquet
from nlp.entity_extraction.regex_extractor import extract_and_enrich_record
from processing.batch.bronze_to_silver.spark_cleaner import build_spark_session
from processing.batch.enrichment.silver_enrichment import (
    run_silver_comments_pipeline,
    run_silver_pipeline,
)
from processing.batch.silver_to_gold.gold_datamarts import build_gold_datamarts
from serving.database.postgres_loader import UnifiedServingPipelineLoader


def test_historical_comments_ingestion_builds_and_uploads_bronze(tmp_path: Path) -> None:
    stages = Mock()
    stages.download.return_value = tmp_path / "raw" / "RC_2026-07.zst"

    def extract(**kwargs: object) -> dict[str, int]:
        path = kwargs["output_path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"id": "c1", "subreddit": "iphone", "body": "battery drain"}\n', encoding="utf-8")
        return {"matched_records": 1}

    def build(**kwargs: object) -> dict[str, int]:
        path = kwargs["parquet_path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"mock comment parquet")
        return {"rows": 1}

    stages.extract.side_effect = extract
    stages.bronze.side_effect = build
    with (
        patch.object(runner, "load_dotenv", Mock()),
        patch.object(runner, "download_reddit_archive", stages.download),
        patch.object(runner, "extract_subreddit", stages.extract),
        patch.object(runner, "profile_filtered_posts", stages.profile),
        patch.object(runner, "build_bronze_parquet", stages.bronze),
        patch.object(runner, "upload_bronze_to_s3", stages.upload),
    ):
        result = runner.main([
            "--year", "2026", "--month", "7",
            "--data-type", "comments",
            "--torrent-dir", str(tmp_path / "torrents"),
            "--raw-dir", str(tmp_path / "raw"),
            "--work-dir", str(tmp_path / "work"),
            "--upload-s3", "--bucket", "test-bucket", "--region", "ap-southeast-1",
        ])
    assert result.name == "iphone_comments_2026_07.parquet"
    stages.profile.assert_not_called()
    stages.upload.assert_called_once_with(
        result,
        "test-bucket",
        "bronze/comments/year=2026/month=07/iphone_comments_2026_07.parquet",
        "ap-southeast-1",
    )


def test_end_to_end_posts_and_comments_medallion_pipeline(tmp_path: Path) -> None:
    storage_cfg = StorageConfig(
        project_root=tmp_path,
        raw_local_dir=tmp_path / "raw",
        use_s3=False,
    )
    storage_cfg.ensure_local_dirs()

    # 1. Build Bronze Posts & Bronze Comments from JSONL
    posts_jsonl = tmp_path / "posts.jsonl"
    posts_jsonl.write_text(
        "\n".join([
            '{"id":"p1","author":"alice","author_fullname":"t2_a1","title":"iPhone 16 Pro battery drain on iOS 18.1","selftext":"My phone loses 30 percent overnight.","score":45,"num_comments":12,"upvote_ratio":0.92,"permalink":"/r/iphone/p1","url":"https://reddit.com/r/iphone/p1","domain":"self.iphone","post_hint":"self","total_awards_received":1,"edited":false,"locked":false,"spoiler":false,"over_18":false,"stickied":false,"is_original_content":true,"link_flair_text":"Issue","subreddit":"iphone","created_utc":1782864000}',
            '{"id":"p2","author":"spammer","author_fullname":"t2_s1","title":"cheap iphone case sale deal","selftext":"check link","score":2,"num_comments":0,"upvote_ratio":0.5,"permalink":"/r/iphone/p2","url":"https://spam.example/cheap-iphone-case-sale-deal","domain":"spam.example","post_hint":"link","total_awards_received":0,"edited":false,"locked":false,"spoiler":false,"over_18":false,"stickied":false,"is_original_content":false,"link_flair_text":null,"subreddit":"iphone","created_utc":1782950400}',
        ]) + "\n",
        encoding="utf-8",
    )
    comments_jsonl = tmp_path / "comments.jsonl"
    comments_jsonl.write_text(
        "\n".join([
            '{"id":"c1","body":"Same battery drain on my iPhone 16 Pro after iOS 18.1 update!","created_utc":1782867600,"edited":false,"score":15,"author":"bob","author_fullname":"t2_b1","parent_id":"t3_p1","link_id":"t3_p1","is_submitter":false,"permalink":"/r/iphone/p1/c1","subreddit":"iphone","total_awards_received":0,"controversiality":1,"stickied":false}',
            '{"id":"c2","body":"[removed]","created_utc":1782868000,"edited":false,"score":1,"author":"iphone-ModTeam","author_fullname":"t2_m1","parent_id":"t1_c1","link_id":"t3_p1","is_submitter":false,"permalink":"/r/iphone/p1/c2","subreddit":"iphone","total_awards_received":0,"controversiality":0,"stickied":true}',
            '{"id":"c3","body":"Thanks, how do I reset battery calibration?","created_utc":1782869000,"edited":true,"score":4,"author":"alice","author_fullname":"t2_a1","parent_id":"t1_c1","link_id":"t3_p1","is_submitter":true,"permalink":"/r/iphone/p1/c3","subreddit":"iphone","total_awards_received":0,"controversiality":0,"stickied":false}',
        ]) + "\n",
        encoding="utf-8",
    )

    build_bronze_parquet(
        posts_jsonl,
        Path(storage_cfg.bronze_posts_path) / "year=2026/month=07/posts.parquet",
        ingest_period="2026-07",
    )
    build_bronze_parquet(
        comments_jsonl,
        Path(storage_cfg.bronze_comments_path) / "year=2026/month=07/comments.parquet",
        ingest_period="2026-07",
    )

    exec_cfg = PipelineExecutionConfig(
        silver_engine="pyspark_lexicon",
        batch_gold_engine="spark_sql",
        stream_engine="apache_flink",
        serving_backend="sqlite_local",
        schema_paradigm="galaxy",
    )
    taxonomy_cfg = DomainTaxonomyConfig()
    spark = build_spark_session("Test_Posts_And_Comments_Medallion", storage_cfg)
    try:
        # 2. Silver Posts & Silver Comments
        silver_posts = run_silver_pipeline(spark, storage_cfg, taxonomy_cfg, exec_cfg=exec_cfg).toPandas()
        assert {"post_hint", "is_post_spam", "match_percent", "post_status", "acc_deleted", "post_deleted"}.issubset(silver_posts.columns)
        spam_row = silver_posts[silver_posts["post_id"] == "p2"].iloc[0]
        assert bool(spam_row["is_post_spam"]) is True
        assert spam_row["post_status"] == "Active"

        silver_comments = run_silver_comments_pipeline(spark, storage_cfg, taxonomy_cfg, exec_cfg=exec_cfg).toPandas()
        assert len(silver_comments) == 3
        c1 = silver_comments[silver_comments["comment_id"] == "c1"].iloc[0]
        c2 = silver_comments[silver_comments["comment_id"] == "c2"].iloc[0]
        c3 = silver_comments[silver_comments["comment_id"] == "c3"].iloc[0]
        assert c1["post_id"] == "p1"
        assert c1["parent_clean"] == "p1"
        assert int(c1["controversiality"]) == 1
        assert bool(c2["deleted_by_mod"]) is True
        assert bool(c2["cmt_deleted"]) is True
        assert c2["parent_clean"] == "c1"
        assert bool(c3["is_submitter"]) is True
        assert bool(c3["is_question"]) is True

        # 3. Gold Data Marts (10 existing + comment_analytics)
        marts = build_gold_datamarts(spark, storage_cfg, exec_cfg=exec_cfg)
        assert "comment_analytics" in marts
        cmt_mart = marts["comment_analytics"].toPandas()
        assert int(cmt_mart["total_comments"].sum()) == 3
        assert int(cmt_mart["mod_deleted_count"].sum()) == 1
        assert int(cmt_mart["controversial_count"].sum()) == 1

        # 4. Serving Layer (SQLite Galaxy Schema + gold_* + fact_comment_activity)
        db_cfg = DatabaseConfig(use_sqlite_fallback=True, sqlite_path=str(tmp_path / "serving.db"))
        loader = UnifiedServingPipelineLoader(storage_cfg, db_cfg, exec_cfg=exec_cfg)
        try:
            loader.initialize_schema()
            loader.sync_dimensions_and_facts(spark=spark)
            gold_counts = loader.sync_gold_marts(spark=spark, mart_names=ALL_GOLD_MART_NAMES)
            assert gold_counts["gold_comment_analytics"] == len(cmt_mart)
            cmt_fact_rows = loader.sync_comments_fact(spark=spark)
            assert cmt_fact_rows == 3
            with loader.engine.connect() as conn:
                fact_cnt = conn.execute(text("SELECT COUNT(*) FROM fact_comment_activity")).scalar_one()
                author_cnt = conn.execute(text("SELECT COUNT(*) FROM dim_author")).scalar_one()
            assert fact_cnt == 3
            assert author_cnt == 3
        finally:
            loader.engine.dispose()
    finally:
        spark.stop()


class CommentPipelineTestCase(unittest.TestCase):
    def test_historical_comments_ingestion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            test_historical_comments_ingestion_builds_and_uploads_bronze(Path(td))

    def test_end_to_end_medallion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            test_end_to_end_posts_and_comments_medallion_pipeline(Path(td))

    def test_silver_entity_canonicalization(self) -> None:
        cfg = DomainTaxonomyConfig()
        cases = [
            ("iPhone 13Pro battery issue", "iPhone 13 Pro", "iOS Unspecified"),
            ("iPhone13 Pro on ios 18.1 beta", "iPhone 13 Pro", "iOS 18.1 Beta"),
            ("Iphone 13 screen flicker", "iPhone 13", "iOS Unspecified"),
            ("iPhone 3 Pro and iPhone 9 on iOS 24.5", "Other / Unspecified", "iOS Unspecified"),
            ("Upgraded from iPhone 9 to iPhone 16 Pro on iOS 24.5 then iOS 18.2", "iPhone 16 Pro", "iOS 18.2"),
        ]
        for title, exp_model, exp_ios in cases:
            _, model, ios, _, _, _ = extract_and_enrich_record(title, "", "", cfg)
            self.assertEqual(model, exp_model)
            self.assertEqual(ios, exp_ios)

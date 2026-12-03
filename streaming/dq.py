"""
데이터 품질(DQ) 게이트 + DLQ(Dead Letter Queue)
------------------------------------------------
정제된 silver 레코드가 실제로 신뢰할 수 있는지 명시적 기대치(expectations)로 판정하고,
통과분과 격리분(quarantine)을 분리한다.

설계 의도
- "조용히 필터링(where title is null)"은 데이터 손실을 추적할 수 없게 만든다.
  대신 **떨어진 레코드를 이유와 함께 격리 테이블에 보존**해, 나중에 원인 분석·재처리·
  프로듀서 버그 발견이 가능하게 한다. (레이크하우스판 Dead Letter Queue)
- 매 마이크로배치의 통과율/규칙별 실패 수를 지표 테이블에 남겨,
  프레시니스/SLA 모니터링(monitoring)이 품질 저하를 조기에 감지하도록 한다.

I/O는 없다. DataFrame → DataFrame 변환이라 로컬 SparkSession으로 단위 테스트된다.
"""
import json

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# ── 기대치 정의 ───────────────────────────────────────────────
# 각 규칙: (규칙명, "통과 조건" Column). 조건이 참이면 통과, 거짓이면 해당 규칙 위반.
# 순서가 곧 우선순위 — dq_reason에는 위반한 규칙 중 첫 번째가 대표로 기록된다.
def _expectations() -> list[tuple[str, Column]]:
    return [
        # 식별자: 프로듀서가 만드는 16자리 hex(SHA-256 앞 16자리)여야 한다
        ("id_format", F.col("id").rlike("^[0-9a-f]{16}$")),
        # 제목: 비어 있으면 기사로서 의미가 없다
        ("title_present", F.col("title").isNotNull() & (F.length(F.trim("title")) > 0)),
        # 제목 길이 상한: 비정상적으로 긴 제목은 파싱 오류일 확률이 높다
        ("title_len_sane", F.length("title") <= 500),
        # 링크: 원문 추적·중복판정의 근거. http(s) URL이어야 한다
        ("link_valid", F.col("link").rlike("^https?://")),
        # 출처: 집계·파티션 키로 쓰이므로 결측 불가
        ("source_present", F.col("source").isNotNull() & (F.length(F.trim("source")) > 0)),
        # 발행시각 파싱 성공 여부 (실패 시 clean_silver가 kafka_ts로 폴백하므로 not null이지만,
        #  파싱 자체를 추적하기 위해 미래 시각을 별도 규칙으로 검사)
        ("published_present", F.col("published_at").isNotNull()),
        # 미래 기사 차단: 타임존 오파싱/조작을 걸러낸다 (1일 여유)
        ("published_not_future", F.col("published_at") <= F.current_timestamp() + F.expr("INTERVAL 1 DAY")),
        # 과거 하한: 1970 근처 등 명백한 파싱 오류 차단
        ("published_not_ancient", F.col("published_at") >= F.lit("2000-01-01").cast("timestamp")),
    ]


RULE_NAMES = [name for name, _ in _expectations()]


def annotate_dq(df: DataFrame) -> DataFrame:
    """레코드마다 위반 규칙 배열(_dq_reasons)과 대표 사유(_dq_reason)를 부착한다."""
    # 위반한 규칙명만 배열로 모은다 (통과한 규칙은 null → 제거)
    failed_array = F.array_compact(
        F.array(*[F.when(~cond, F.lit(name)) for name, cond in _expectations()])
    )
    return (
        df
        .withColumn("_dq_reasons", failed_array)
        .withColumn("_dq_reason", F.element_at("_dq_reasons", 1))  # 대표 사유(첫 위반)
        .withColumn("_dq_pass", F.size("_dq_reasons") == 0)
    )


def split_valid_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    정제된 silver DataFrame을 (통과분, 격리분)으로 분리한다.

    - 통과분: silver 스키마 그대로
    - 격리분: silver 스키마 + dq_reason, dq_reasons(JSON), failed_at
    """
    annotated = annotate_dq(df)

    valid = (
        annotated.filter(F.col("_dq_pass"))
        .drop("_dq_reasons", "_dq_reason", "_dq_pass")
    )
    quarantine = (
        annotated.filter(~F.col("_dq_pass"))
        .withColumn("dq_reason", F.col("_dq_reason"))
        .withColumn("dq_reasons", F.to_json("_dq_reasons"))
        .withColumn("failed_at", F.current_timestamp())
        .drop("_dq_reasons", "_dq_reason", "_dq_pass")
    )
    return valid, quarantine


def compute_metrics(valid: DataFrame, quarantine: DataFrame) -> DataFrame:
    """
    이번 배치의 품질 지표 1행을 만든다.

    반환 컬럼: batch_ts, dt, total_count, passed_count, quarantined_count,
             pass_rate, rule_failures(JSON: 규칙별 위반 수)
    """
    spark = valid.sparkSession
    passed = valid.count()

    # 규칙별 위반 건수 집계 (격리분을 다시 annotate)
    if quarantine.rdd.isEmpty():
        rule_failures: dict[str, int] = {}
        quarantined = 0
    else:
        annotated = annotate_dq(quarantine.select(*_source_cols(quarantine)))
        exploded = annotated.select(F.explode("_dq_reasons").alias("rule"))
        counts = exploded.groupBy("rule").count().collect()
        rule_failures = {r["rule"]: r["count"] for r in counts}
        quarantined = quarantine.count()

    total = passed + quarantined
    pass_rate = (passed / total) if total else 1.0

    row = [(
        passed, quarantined, total, float(pass_rate), json.dumps(rule_failures, ensure_ascii=False),
    )]
    return (
        spark.createDataFrame(row, ["passed_count", "quarantined_count", "total_count",
                                    "pass_rate", "rule_failures"])
        .withColumn("batch_ts", F.current_timestamp())
        .withColumn("dt", F.current_date())
        .select("batch_ts", "dt", "total_count", "passed_count", "quarantined_count",
                "pass_rate", "rule_failures")
    )


def _source_cols(quarantine: DataFrame) -> list[str]:
    """격리 DataFrame에서 원본 silver 컬럼만 골라 재판정에 쓴다."""
    drop = {"dq_reason", "dq_reasons", "failed_at"}
    return [c for c in quarantine.columns if c not in drop]

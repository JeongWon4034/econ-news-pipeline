"""
정제 변환 로직 (silver)
-----------------------
Kafka 원천 이벤트(bronze 형태)를 silver 스키마로 정제하는 순수 변환 함수 모음.

이 모듈에는 SparkSession 생성이나 I/O(read/write)를 두지 않는다.
입력 DataFrame → 출력 DataFrame 변환만 담당하므로, 로컬 SparkSession만 있으면
파이프라인 전체를 띄우지 않고도 단위 테스트할 수 있다. (tests/test_transforms.py)
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# silver 최종 컬럼 순서 (bronze/quarantine와 공유)
SILVER_COLUMNS = ["id", "source", "title", "body", "link", "published_at", "ingested_at", "dt"]


def clean_silver(raw_df: DataFrame) -> DataFrame:
    """
    bronze 형태 이벤트를 silver 스키마로 정제한다.

    - summary의 HTML 태그 제거 → body
    - 연속 공백 정리
    - published_raw 파싱(실패 시 kafka_ts로 대체) → published_at
    - ingested_at 타임스탬프 변환
    - dt(발행 일자) 파생

    ⚠️ 여기서는 필터링/중복제거를 하지 않는다. 품질 판정은 dq.py가,
       중복제거는 호출부가 담당한다 (책임 분리).
    """
    return (
        raw_df
        # HTML 태그 제거 후 공백 정리
        .withColumn("body", F.regexp_replace(F.coalesce("summary", F.lit("")), "<[^>]+>", ""))
        .withColumn("body", F.trim(F.regexp_replace("body", r"\s+", " ")))
        # 발행시각: RSS 문자열 파싱 실패 시 Kafka 수신시각으로 폴백
        .withColumn("published_at", F.coalesce(F.to_timestamp("published_raw"), F.col("kafka_ts")))
        .withColumn("ingested_at", F.to_timestamp("ingested_at"))
        .withColumn("dt", F.to_date("published_at"))
        .select(*SILVER_COLUMNS)
    )

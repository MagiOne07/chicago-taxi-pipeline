"""spark-submit entrypoint: silver -> gold aggregates."""
import argparse
import logging

from taxi_pipeline.transform import gold
from taxi_pipeline.transform.session import get_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--period", required=True, help="Month to process, YYYY-MM")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    spark = get_spark(f"silver_to_gold_{args.period}")
    try:
        gold.run(spark, args.period)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

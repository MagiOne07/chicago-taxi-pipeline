"""spark-submit entrypoint: bronze -> silver driven by a data contract."""
import argparse
import logging

from taxi_pipeline.data_contract import load_contract
from taxi_pipeline.transform import engine
from taxi_pipeline.transform.session import get_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--contract", required=True, help="Path to the YAML data contract")
    parser.add_argument("--period", required=True, help="Month to process, YYYY-MM")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    contract = load_contract(args.contract)
    spark = get_spark(f"bronze_to_silver_{contract.name}_{args.period}")
    try:
        engine.run(spark, contract, args.period)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

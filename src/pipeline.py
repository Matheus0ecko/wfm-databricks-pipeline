"""Job do Databricks: lê as ligações brutas do Volume e grava as tabelas Delta bronze/silver/gold."""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # o job roda este arquivo como script

from pyspark.sql import SparkSession  # noqa: E402

from transforms import RAW_SCHEMA, parse_raw, quality_report, to_gold, to_silver  # noqa: E402


def check(report: dict) -> None:
    if not report["linhas"] or report["espera_negativa"] or report["atendida_sem_agente"]:
        raise RuntimeError(f"Falha de qualidade de dados: {report}")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", default="wfm")
    p.add_argument("--source", required=True, help="pasta com os .txt brutos no Volume")
    args = p.parse_args(argv)

    spark = SparkSession.builder.getOrCreate()
    schema = f"{args.catalog}.{args.schema}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

    bronze = parse_raw(spark.read.csv(args.source, sep="\t", header=False, schema=RAW_SCHEMA))
    bronze.write.mode("overwrite").saveAsTable(f"{schema}.chamadas_bronze")

    silver = to_silver(bronze)
    report = quality_report(silver)
    print(f"Qualidade: {report}")
    check(report)
    silver.write.mode("overwrite").saveAsTable(f"{schema}.chamadas_silver")

    to_gold(silver).write.mode("overwrite").saveAsTable(f"{schema}.demanda_intervalo_gold")


if __name__ == "__main__":
    main()

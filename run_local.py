"""Roda o mesmo pipeline localmente (Spark local) e exporta as camadas para CSV.

Uso: python run_local.py <pasta_com_txt_brutos> <pasta_saida>

Saídas:
  demanda_intervalo.csv   gold: 1 linha por intervalo de 30 min (insumo do forecast e do monitor)
  chamadas_pico.csv       silver filtrado: dias úteis, 10h-12h (insumo da simulação de filas)
"""
import glob
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from pipeline import check  # noqa: E402
from transforms import RAW_SCHEMA, parse_raw, quality_report, to_gold, to_silver  # noqa: E402


def main(source: str, out: str) -> None:
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.master("local[*]").appName("wfm-local")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # lista explícita: no Windows, o glob do Hadoop exige winutils.exe e trava sem ele
    files = sorted(glob.glob(os.path.join(source, "*.txt")))
    bronze = parse_raw(spark.read.csv(files, sep="\t", header=False, schema=RAW_SCHEMA))
    silver = to_silver(bronze).cache()
    report = quality_report(silver)
    print(f"bronze: {bronze.count():,} linhas | silver: {report}")
    check(report)

    gold = to_gold(silver).toPandas()
    gold.to_csv(os.path.join(out, "demanda_intervalo.csv"), index=False)
    print(f"gold: {len(gold):,} intervalos -> demanda_intervalo.csv")

    # domingo a quinta (semana útil em Israel), 10h-12h: o pico da operação
    peak = silver.filter(F.dayofweek("arrival_ts").between(1, 5) & F.hour("arrival_ts").between(10, 11))
    peak = peak.select("arrival_ts", "interval_start", "answered", "wait_s", "handle_time_s").toPandas()
    peak.sort_values("arrival_ts").to_csv(os.path.join(out, "chamadas_pico.csv"), index=False)
    print(f"pico: {len(peak):,} ligações -> chamadas_pico.csv")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])

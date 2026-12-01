"""Transformações bronze -> silver -> gold das ligações reais do call center (PySpark).

Fonte: "Anonymous Bank" call center, 1999 (Technion SEE Lab), ~444 mil ligações.
Cada linha percorre URA (vru) -> fila (q) -> atendimento (ser) ou abandono (HANG).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

INTERVAL_S = 1800
SL_TARGET_S = 20

# O arquivo bruto tem um número de linha antes das 18 colunas do cabeçalho, por isso 19 nomes.
RAW_COLUMNS = [
    "row_id", "vru_line", "call_id", "customer_id", "priority", "type", "date",
    "vru_entry", "vru_exit", "vru_time", "q_start", "q_exit", "q_time", "outcome",
    "ser_start", "ser_exit", "ser_time", "server", "day_of_week",
]
# Esquema explícito: sem ele o Spark conta as colunas pela 1ª linha (cabeçalho, 18) e falha.
RAW_SCHEMA = StructType([StructField(c, StringType()) for c in RAW_COLUMNS])
NO_TIME = "0:00:00"  # o sistema usa 0:00:00 para "não passou por esta etapa"


def parse_raw(raw: DataFrame) -> DataFrame:
    """Recebe o TSV lido com RAW_SCHEMA e descarta a linha de cabeçalho de cada arquivo."""
    return raw.filter(F.col("row_id") != "vru.line")


def _ts(date_col: str, time_col: str):
    day = F.concat(F.lit("19"), F.col(date_col))  # 990101 -> 19990101
    return F.when(F.col(time_col) == NO_TIME, None).otherwise(
        F.to_timestamp(F.concat_ws(" ", day, F.col(time_col)), "yyyyMMdd H:mm:ss"))


def to_silver(bronze: DataFrame) -> DataFrame:
    """Uma linha por ligação oferecida aos agentes, com chegada, espera, desfecho e TMA.

    Oferecida = atendida (AGENT) ou abandonada já na fila (HANG com q_start).
    Fica de fora: quem desligou ainda na URA e PHANTOM (registro sem ligação real).
    """
    outcome = F.trim("outcome")
    queued = F.col("q_start") != NO_TIME
    answered = outcome == "AGENT"
    return (
        bronze
        .filter(answered | ((outcome == "HANG") & queued))
        .dropDuplicates(["vru_line", "call_id"])
        .withColumn("arrival_ts", F.coalesce(_ts("date", "q_start"), _ts("date", "vru_exit")))
        .filter(F.col("arrival_ts").isNotNull())
        .select(
            F.concat_ws("-", "vru_line", "call_id").alias("call_key"),
            "arrival_ts",
            F.to_timestamp(F.from_unixtime(
                F.floor(F.unix_timestamp("arrival_ts") / INTERVAL_S) * INTERVAL_S)).alias("interval_start"),
            F.trim("type").alias("type"),
            F.col("priority").cast("int").alias("priority"),
            answered.alias("answered"),
            F.col("q_time").cast("int").alias("wait_s"),
            F.when(answered, F.col("ser_time").cast("int")).alias("handle_time_s"),
            F.when(answered, F.col("server")).alias("server"),
        )
    )


def to_gold(silver: DataFrame) -> DataFrame:
    """Demanda e desempenho reais por intervalo de 30 min: insumo do forecast e do dimensionamento."""
    ans = F.col("answered")
    return (
        silver.groupBy("interval_start")
        .agg(
            F.count("*").alias("offered"),
            F.sum(ans.cast("int")).alias("answered"),
            F.sum((~ans).cast("int")).alias("abandoned"),
            # SLA 80/20 no padrão de mercado: atendidas em até 20 s sobre oferecidas
            (F.sum((ans & (F.col("wait_s") <= SL_TARGET_S)).cast("int")) / F.count("*")).alias("service_level"),
            F.avg(F.when(ans & (F.col("handle_time_s") > 0), F.col("handle_time_s"))).alias("aht_s"),
            F.avg(F.when(ans, F.col("wait_s"))).alias("asa_s"),
            F.countDistinct("server").alias("agents_active"),
        )
        .orderBy("interval_start")
    )


def quality_report(silver: DataFrame) -> dict:
    """Checagens que bloqueiam o job se os dados vierem quebrados."""
    row = silver.agg(
        F.count("*").alias("linhas"),
        F.sum((F.col("wait_s") < 0).cast("int")).alias("espera_negativa"),
        F.sum((F.col("answered") & F.col("server").isNull()).cast("int")).alias("atendida_sem_agente"),
    ).first()
    return row.asDict()

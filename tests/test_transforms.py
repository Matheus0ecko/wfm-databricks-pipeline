import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from transforms import RAW_SCHEMA, parse_raw, quality_report, to_gold, to_silver

HEADER = ["vru.line", "call_id", "customer_id", "priority", "type", "date", "vru_entry", "vru_exit",
          "vru_time", "q_start", "q_exit", "q_time", "outcome", "ser_start", "ser_exit", "ser_time",
          "server", "day.of.week", None]


def row(n, line, cid, outcome, q_start, q_time, ser_time, server, vru_exit="10:00:05", typ="PS"):
    return [str(n), line, cid, "1", "2", typ, "990103", "10:00:00", vru_exit, "5", q_start,
            "10:01:00", str(q_time), outcome, "10:01:00", "10:03:00", str(ser_time), server, "sunday"]


# linhas no formato real do arquivo (19 campos; o cabeçalho tem 18)
RAW = [
    HEADER,
    row(1, "AA0101", "1", "AGENT", "10:00:05", 10, 120, "DORIT"),             # fila, atendida em 10 s
    row(2, "AA0101", "1", "AGENT", "10:00:05", 10, 120, "DORIT"),             # duplicada
    row(3, "AA0102", "1", "AGENT", "0:00:00", 0, 200, "SHLOMO", "10:20:00"),  # sem fila: chegada = vru_exit
    row(4, "AA0101", "2", "AGENT", "10:10:00", 60, 100, "MICHAL", typ=" TT"),  # atendida fora do SLA
    row(5, "AA0101", "3", "HANG", "10:15:00", 30, 0, "NO_SERVER"),            # abandono na fila
    row(6, "AA0101", "4", "HANG", "0:00:00", 0, 0, "NO_SERVER"),              # desligou na URA: fora
    row(7, "AA0101", "5", "PHANTOM", "10:16:00", 0, 0, "NO_SERVER"),          # phantom: fora
    row(8, "AA0101", "6", "AGENT", "10:40:00", 0, 90, "DORIT"),               # outro intervalo
]


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def silver(spark):
    raw = spark.createDataFrame(RAW, RAW_SCHEMA)
    return to_silver(parse_raw(raw))


def test_silver_keeps_only_offered_calls(silver):
    assert sorted(r.call_key for r in silver.collect()) == ["AA0101-1", "AA0101-2", "AA0101-3", "AA0101-6", "AA0102-1"]


def test_silver_fields(silver):
    # formata no Spark: collect() converteria o horário para o fuso local da máquina
    fmt = "yyyy-MM-dd HH:mm"
    rows = {r.call_key: r for r in silver.select(
        "*", F.date_format("arrival_ts", fmt).alias("arr"), F.date_format("interval_start", fmt).alias("itv")
    ).collect()}
    assert rows["AA0102-1"].arr == "1999-01-03 10:20"
    assert rows["AA0101-1"].itv == "1999-01-03 10:00"
    assert rows["AA0101-2"].type == "TT"
    assert rows["AA0101-3"].answered is False and rows["AA0101-3"].server is None


def test_gold_metrics(silver):
    g = {r.interval_start.minute: r for r in to_gold(silver).collect()}
    first = g[0]
    assert (first.offered, first.answered, first.abandoned) == (4, 3, 1)
    assert first.service_level == pytest.approx(2 / 4)   # 2 atendidas em até 20 s / 4 oferecidas
    assert first.aht_s == pytest.approx((120 + 200 + 100) / 3)
    assert first.agents_active == 3
    assert g[30].offered == 1


def test_quality_report(silver):
    assert quality_report(silver) == {"linhas": 5, "espera_negativa": 0, "atendida_sem_agente": 0}

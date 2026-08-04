# src/ptax_pipeline/bronze/ingest_historico.py

import argparse
import uuid
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo


from pyspark.sql import Window
from pyspark.sql import SparkSession, DataFrame
from ptax_pipeline.spark_utils import get_spark_session
from pyspark.sql.types import StructType, StructField, StringType, DateType, BooleanType, TimestampType
from pyspark.sql import functions as F
import json

from pyspark.sql.types import StructType, StructField, DateType, StringType

from ptax_pipeline.bronze.api_client import buscar_cotacoes_periodo

BRONZE_SCHEMA_TABELA = StructType([
    StructField("data_referencia", DateType(), nullable=False),
    StructField("tem_cotacao", BooleanType(), nullable=False),
    StructField("raw_json", StringType(), nullable=True),
    StructField("endpoint_origem", StringType(), nullable=False),
    StructField("data_ingestao", TimestampType(), nullable=False),
    StructField("execucao_id", StringType(), nullable=False),
])


def gerar_calendario(data_inicial: date, data_final: date) -> list[date]:
    """
    Gera a lista de TODAS as datas do calendário entre data_inicial e data_final
    (inclusive), um item por dia -- inclusive fins de semana.
    Usada pra comparar com o que a API retornou e descobrir os dias "sem pregão".
    """
    qtd_dias = (data_final - data_inicial).days
    
    return [data_inicial + timedelta(d) for d in range(0,qtd_dias + 1)]


def buscar_historico_completo(ano_inicial: int) -> list[dict]:
    """
    Orquestra o loop ano a ano (ano_inicial até o ano atual), chamando
    buscar_cotacoes_periodo() uma vez por ano e acumulando o resultado.
    """
    now_year = datetime.now().year
    cotacoes_acumuladas = []
    for year_r in range(ano_inicial, now_year + 1):
        cotacoes_acumuladas += buscar_cotacoes_periodo(date(year_r,1,1), date(year_r,12,31))
    
    return cotacoes_acumuladas


def montar_linhas_bronze(
    spark: SparkSession,
    cotacoes_api: list[dict],
    calendario_completo: list[date],
    execucao_id: str,
) -> DataFrame:
    """
    Cruza o calendário completo com as cotações vindas da API via LEFT JOIN
    no Spark, retornando um DataFrame já no formato da tabela Bronze.
    """

    # PASSO 1: DataFrame do calendário -- uma linha por dia, uma coluna só.
    # Cada tupla precisa ter só 1 elemento (por isso a vírgula: (d,)),
    # já que estamos criando um DataFrame de 1 coluna.
    df_calendario = spark.createDataFrame(
        [(d,) for d in calendario_completo],
        ["data_referencia"],
    )

    # PASSO 2: DataFrame das cotações. Pra cada item vindo da API, extraímos
    # a DATA (sem hora) do campo dataHoraCotacao, e serializamos o item
    # inteiro de volta pra string JSON (é isso que vira o raw_json).
    linhas_cotacoes = []
    for item in cotacoes_api:
        data_hora_completa = item["dataHoraCotacao"]           # string completa, com hora
        data_str = item["dataHoraCotacao"][:10]            # "2026-07-01 13:11:..." -> "2026-07-01"
        data_cotacao = date.fromisoformat(data_str)        # string -> objeto date
        raw_json_str = json.dumps(item)                    # dict -> string JSON
        linhas_cotacoes.append((data_cotacao, data_hora_completa, raw_json_str))

    schema_cotacoes = StructType([
        StructField("data_cotacao", DateType(), nullable=False),
        StructField("data_hora_completa", StringType(), nullable=False),
        StructField("raw_json", StringType(), nullable=False),
    ])

    df_cotacoes = spark.createDataFrame(
        linhas_cotacoes,
        schema=schema_cotacoes,
    )
    
    # Deduplica por data_cotacao, mantendo só o registro com dataHoraCotacao mais recente
    window_dedup = Window.partitionBy("data_cotacao").orderBy(F.col("data_hora_completa").desc())

    df_cotacoes = (
        df_cotacoes
        .withColumn("_rn", F.row_number().over(window_dedup))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .drop("data_hora_completa")
    )

    # PASSO 3: LEFT JOIN -- mantém TODAS as linhas do calendário, mesmo que
    # não exista cotação correspondente (aí raw_json vem null).
    df_join = df_calendario.join(
        df_cotacoes,
        df_calendario["data_referencia"] == df_cotacoes["data_cotacao"],
        "left",
    )

    # PASSO 4: adicionar as colunas que faltam pra bater com BRONZE_SCHEMA_TABELA.
    # tem_cotacao é derivado: True quando encontramos raw_json no join, False quando não.
    df_final = (
        df_join
        .withColumn("tem_cotacao", F.col("raw_json").isNotNull())
        .withColumn("endpoint_origem", F.lit("CotacaoDolarPeriodo"))
        .withColumn("data_ingestao", F.lit(datetime.now()))
        .withColumn("execucao_id", F.lit(execucao_id))
        .select(
            "data_referencia",
            "tem_cotacao",
            "raw_json",
            "endpoint_origem",
            "data_ingestao",
            "execucao_id",
        )
    )

    return df_final


def gravar_bronze(spark: SparkSession, df: DataFrame, catalog: str, schema: str,
                   data_inicial: date, data_final: date) -> None:
    """
    Grava as linhas na tabela {catalog}.{schema}.cotacoes_raw usando replaceWhere,
    sobrescrevendo apenas o intervalo de datas processado.
    """
    df.write.format("delta").mode("overwrite") \
        .option("replaceWhere", f"data_referencia >= '{data_inicial}' AND data_referencia <= '{data_final}'") \
        .saveAsTable(f"{catalog}.{schema}.cotacoes_raw")


def main():
    parser = argparse.ArgumentParser(description="Carga histórica de cotações PTAX")
    parser.add_argument("--catalog", type=str, default="prod")
    parser.add_argument("--bronze-schema", type=str, default="bronze_dev")
    parser.add_argument("--ano-inicial", type=int, default=datetime.now(ZoneInfo("America/Sao_Paulo")).year)
    args = parser.parse_args()

    data_inicial = date(args.ano_inicial, 1, 1)
    data_final = datetime.now(ZoneInfo("America/Sao_Paulo")).date()
    spark = get_spark_session()

    calendario_completo = gerar_calendario(data_inicial=data_inicial, data_final=data_final)
    cotacoes_historico = buscar_historico_completo(ano_inicial=args.ano_inicial)

    df_agregado = montar_linhas_bronze(
        spark=spark,
        cotacoes_api=cotacoes_historico,
        calendario_completo=calendario_completo,
        execucao_id=str(uuid.uuid4()),
    )

    gravar_bronze(
        spark=spark, df=df_agregado,
        catalog=args.catalog, schema=args.bronze_schema,
        data_inicial=data_inicial, data_final=data_final,
    )


if __name__ == "__main__":
    main()
    
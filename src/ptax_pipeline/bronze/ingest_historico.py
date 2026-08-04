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
    TODO: implementar com um loop incrementando timedelta(days=1).
    """
    qtd_dias = (data_final - data_inicial).days
    
    return [data_inicial + timedelta(d) for d in range(0,qtd_dias + 1)]


def buscar_historico_completo(ano_inicial: int) -> list[dict]:
    """
    Orquestra o loop ano a ano (ano_inicial até o ano atual), chamando
    buscar_cotacoes_periodo() uma vez por ano e acumulando o resultado.
    TODO: usar datetime.now().year como limite superior.
    TODO: para cada ano, chamar buscar_cotacoes_periodo(date(ano,1,1), date(ano,12,31))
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

    TODO 1: montar o predicado de replaceWhere, ex:
            f"data_referencia >= '{data_inicial}' AND data_referencia <= '{data_final}'"
    TODO 2: df.write.format("delta").mode("overwrite") \
              .option("replaceWhere", predicado) \
              .saveAsTable(f"{catalog}.{schema}.cotacoes_raw")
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
    
    

# def buscar_cotacoes_periodo(data_inicial: date, data_final: date) -> list[dict]:
#     """
#     Busca cotações PTAX para um intervalo de datas usando CotacaoDolarPeriodo.

#     Regras já mapeadas na exploração da API:
#     - A API já filtra fins de semana/feriados sozinha (não retorna esses dias).
#     - Resposta vem no formato {"value": [...]}; pode vir vazio.
#     - Sem necessidade de paginação testada até 1 ano; mesmo assim, considere
#       logar um aviso se o volume vier suspeito (ex: > 366 registros).

#     Comportamento esperado em caso de falha:
#     - Até MAX_TENTATIVAS tentativas em caso de erro de rede/timeout/HTTP 5xx.
#     - Espera ESPERA_ENTRE_TENTATIVAS_SEGUNDOS entre tentativas.
#     - Se esgotar as tentativas, levanta a exceção (não engole o erro).

#     Args:
#         data_inicial: primeira data do intervalo (inclusive)
#         data_final: última data do intervalo (inclusive)

#     Returns:
#         Lista de dicionários, cada um representando um item do campo "value"
#         da resposta da API (pode ser lista vazia se não houver pregão no período).

#     Raises:
#         requests.exceptions.RequestException: se todas as tentativas falharem.
#     """
#     # TODO 1: montar os params (@dataInicial, @dataFinalCotacao, $format=json)
#     #         usando _formatar_data_ptax()
#     # TODO 2: loop de tentativas (for ou while, até MAX_TENTATIVAS)
#     # TODO 3: dentro do loop: requests.get(..., params=..., timeout=...)
#     # TODO 4: response.raise_for_status() -- isso já trata HTTP 4xx/5xx como exceção
#     # TODO 5: se sucesso, retornar response.json()["value"]
#     # TODO 6: se exceção de rede, esperar e tentar de novo (exceto na última tentativa,
#     #         aí relança a exceção)
    
#     now_date = datetime.now()
#     now_year = now_date.year()
#     years_extrat = [[f"01-01-{i}",f"12-31-{i}"] for i in range(2016,now_year+1)]
#     returns = []
    
#     for year_extrat in years_extrat:
#         tentativas = 1
#         url_get = BASE_URL + f"?@dataInicial='{year_extrat[0]}'&@dataFinalCotacao='{year_extrat[1]}'&$format=json"
#         while True:
#             try:
#                 data = requests.get(url=url_get, timeout=10)
                
#                 data.raise_for_status()
                
#                 returns += data.json()["value"]
#                 break

#             except (requests.exceptions.HTTPError, requests.exceptions.RequestException) as err:
#                 print(f"Erro HTTP encontrado: {err}")
#                 tentativas += 1
                
#                 if tentativas > MAX_TENTATIVAS:
#                     print("Número máximo de tentativas atingido. Travando execução.")
#                     raise err
                
#                 sleep(ESPERA_ENTRE_TENTATIVAS_SEGUNDOS)
    
#     return returns
        
    
    
# src/ptax_pipeline/silver/transform_cotacoes.py

import argparse
from datetime import datetime

from pyspark.sql.utils import AnalysisException
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from ptax_pipeline.spark_utils import get_spark_session


def descobrir_watermark_silver(spark: SparkSession, catalog: str, silver_schema: str) -> "datetime | None":
    """
    Consulta o MAX(bronze_data_ingestao) já processado na Silver.
    Retorna None se a tabela Silver ainda não existe ou está vazia
    (nesse caso, processamos tudo que existir na Bronze).

    TODO 1: rodar spark.sql(f"SELECT MAX(bronze_data_ingestao) as watermark FROM {catalog}.{silver_schema}.cotacoes")
    TODO 2: extrair o valor via .collect()[0]["watermark"]
    TODO 3: cuidado -- se a tabela não existir ainda, isso vai lançar exceção
            (AnalysisException). Pense em como tratar esse caso (try/except?).
    """
    try:
        result = spark.sql(f"SELECT MAX(bronze_data_ingestao) as watermark FROM {catalog}.{silver_schema}.cotacoes")
        data_watermark = result.collect()[0]["watermark"]
        
        return data_watermark
    
    except AnalysisException as an:
        print(f"tabela {catalog}.{silver_schema}.cotacoes, não foi criada.")
        return None


def ler_incremento_bronze(spark: SparkSession, catalog: str, bronze_schema: str,
                           watermark: "datetime | None") -> DataFrame:
    """
    Lê da Bronze só os dias com tem_cotacao=true e (se watermark existir)
    com data_ingestao maior que o watermark.

    TODO 1: query base: SELECT * FROM {catalog}.{bronze_schema}.cotacoes_raw WHERE tem_cotacao = true
    TODO 2: se watermark não for None, adicionar filtro: AND data_ingestao > '{watermark}'
    """
    query = f"SELECT * FROM {catalog}.{bronze_schema}.cotacoes_raw WHERE tem_cotacao = true"

    if watermark is not None:
        query += f" AND data_ingestao > '{watermark}'"

    return spark.sql(query)


def extrair_e_tipar(df_bronze: DataFrame) -> DataFrame:
    """
    Extrai os campos do raw_json e aplica tipagem + a normalização de
    dataHoraCotacao (arredondar pro segundo).

    TODO 1: usar get_json_object(col("raw_json"), "$.cotacaoCompra").cast("double")
            (mesma ideia pra cotacaoVenda)
    TODO 2: extrair dataHoraCotacao como string, converter pra timestamp
            (dica: to_timestamp), depois arredondar pro segundo
            (dica: date_trunc("second", ...) trunca em vez de arredondar --
            decida se trunc é aceitável ou se você quer round de verdade)
    TODO 3: renomear data_ingestao (da Bronze) para bronze_data_ingestao
    TODO 4: adicionar data_atualizacao_silver = current_timestamp()
    TODO 5: selecionar só as colunas finais, na ordem do schema da Silver
    """
    df_extraido = (
        df_bronze
        .withColumn("cotacao_compra", F.get_json_object(F.col("row_json"), "$.cotacaoCompra").cast("double"))
        .withColumn("cotacao_venda", F.get_json_object(F.col("row_json"), "$.cotacaoVenda").cast("double"))
    )


def merge_silver(spark: SparkSession, df_novo: DataFrame, catalog: str, silver_schema: str) -> None:
    """
    Faz o MERGE INTO na tabela Silver: atualiza se data_referencia já existe,
    insere se é novo.

    TODO: usar DeltaTable.forName(spark, f"{catalog}.{silver_schema}.cotacoes")
          .merge(df_novo, "target.data_referencia = source.data_referencia")
          .whenMatchedUpdateAll()
          .whenNotMatchedInsertAll()
          .execute()

    Cuidado: se a tabela Silver ainda não existir, o merge não funciona --
    nesse caso, você precisa criar a tabela primeiro (ex: df_novo.write...saveAsTable(...))
    """
    pass


def main():
    # TODO: argparse com --catalog, --bronze-schema, --silver-schema
    # TODO: orquestrar: watermark -> ler_incremento_bronze -> extrair_e_tipar -> merge_silver
    # TODO: se ler_incremento_bronze vier vazio, não faz sentido fazer merge -- pula
    pass


if __name__ == "__main__":
    main()
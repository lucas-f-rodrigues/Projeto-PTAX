# src/ptax_pipeline/silver/transform_cotacoes.py

import argparse
from datetime import datetime, timezone


from pyspark.sql.utils import AnalysisException
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from delta.tables import DeltaTable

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
        print(f"Error:{an}")
        return None


def ler_incremento_bronze(spark: SparkSession, catalog: str, bronze_schema: str,
                           watermark: "datetime | None") -> DataFrame:
    """
    Lê da Bronze só os dias com tem_cotacao=true e (se watermark existir)
    com data_ingestao maior que o watermark.
    """
    query = f"SELECT * FROM {catalog}.{bronze_schema}.cotacoes_raw WHERE tem_cotacao = true"

    if watermark is not None:
        watermark_utc = watermark.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
        query += f" AND data_ingestao > '{watermark_utc}'"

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
        .withColumn("cotacao_compra", F.get_json_object(F.col("raw_json"), "$.cotacaoCompra").cast("double"))
        .withColumn("cotacao_venda", F.get_json_object(F.col("raw_json"), "$.cotacaoVenda").cast("double"))
        .withColumn(
            "data_hora_cotacao",
            F.date_trunc("second", F.to_timestamp(F.get_json_object(F.col("raw_json"), "$.dataHoraCotacao")))
        )
        .withColumnRenamed("data_ingestao", "bronze_data_ingestao")
        .withColumn("data_atualizacao_silver", F.current_timestamp())
        .select(
            "data_referencia",
            "cotacao_compra",
            "cotacao_venda",
            "data_hora_cotacao",
            "bronze_data_ingestao",
            "data_atualizacao_silver",
        )
    )
    return df_extraido


def merge_silver(spark: SparkSession, df_novo: DataFrame, catalog: str, silver_schema: str) -> None:
    """
    Faz o MERGE INTO na tabela Silver: atualiza se data_referencia já existe,
    insere se é novo.
    """
    tabela_destino = DeltaTable.forName(spark, f"{catalog}.{silver_schema}.cotacoes")

    (
        tabela_destino.alias("target")
        .merge(
            df_novo.alias("source"),
            "target.data_referencia = source.data_referencia"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )



def main():
    parser = argparse.ArgumentParser(description="Transformacao Silver - cotacoes PTAX")
    parser.add_argument("--catalog", type=str, default="prod")
    parser.add_argument("--bronze-schema", type=str, default="bronze_dev")
    parser.add_argument("--silver-schema", type=str, default="silver_dev")
    args = parser.parse_args()
    
    spark = get_spark_session()
    
    watermark = descobrir_watermark_silver(spark, args.catalog, args.silver_schema)

    df_bronze = ler_incremento_bronze(spark, args.catalog, args.bronze_schema, watermark)

    
    if df_bronze.isEmpty():
        print("nenhum dado novo na bronze para processar na silver.")
        return
    
    df_silver = extrair_e_tipar(df_bronze)
    merge_silver(spark, df_silver, args.catalog, args.silver_schema)
    print(f"Silver atualizada: {df_silver.count()} linha(s) processada(s).")



if __name__ == "__main__":
    main()

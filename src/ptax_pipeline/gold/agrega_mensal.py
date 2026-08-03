# src/ptax_pipeline/gold/agrega_mensal.py

import argparse
from datetime import timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.utils import AnalysisException
from delta.tables import DeltaTable

from ptax_pipeline.spark_utils import get_spark_session


def calcular_agregados_mensais(spark: SparkSession, catalog: str, silver_schema: str) -> DataFrame:
    """
    Lê TODA a Silver e calcula os agregados mensais completos, incluindo
    variação em relação ao mês anterior (via LAG). Volume pequeno, então
    recalcular tudo em memória é barato e garante correção do LAG.
    """
    df_silver = spark.table(f"{catalog}.{silver_schema}.cotacoes")
    
    df_silver = df_silver.withColumn("ano_mes", F.date_format("data_referencia", "yyyy-MM"))
    
    window_asc = Window.partitionBy("ano_mes").orderBy(F.col("data_referencia").asc())
    window_desc = Window.partitionBy("ano_mes").orderBy(F.col("data_referencia").desc())
    
    df_abertura = (
        df_silver
        .withColumn("_rn", F.row_number().over(window_asc))
        .filter(F.col("_rn") == 1)
        .select("ano_mes", F.col("cotacao_venda").alias("cotacao_abertura"))
    )
    
    df_fechamento = (
        df_silver
        .withColumn("_rn", F.row_number().over(window_desc))
        .filter(F.col("_rn") == 1)
        .select("ano_mes", F.col("cotacao_venda").alias("cotacao_fechamento"))
    )
    
    df_status = (
        df_silver
        .groupBy("ano_mes")
        .agg(
            F.avg("cotacao_venda").alias("cotacao_media"),
            F.min("cotacao_venda").alias("cotacao_minima"),
            F.max("cotacao_venda").alias("cotacao_maxima"),
            F.max("data_atualizacao_silver").alias("silver_max_atualizacao")
        )
    )
    
    df_join = (
        df_status
        .join(
            df_abertura,
            on="ano_mes",
            how="inner"
        )
        .join(
            df_fechamento,
            on="ano_mes",
            how="inner"
        )
    )
    
    df_join = df_join.withColumn(
        "variacao_pct_no_mes", ((F.col("cotacao_fechamento") - F.col("cotacao_abertura")) / F.col("cotacao_abertura")) * 100
    )
    
    window_mensal_ordenado = Window.orderBy("ano_mes")

    df_join = df_join.withColumn(
        "variacao_pct_no_mes_anterior",
        F.lag("variacao_pct_no_mes", 1).over(window_mensal_ordenado)
    )

    df_join = df_join.withColumn(
        "variacao_pct_mes_anterior",
        F.col("variacao_pct_no_mes") - F.col("variacao_pct_no_mes_anterior")
    )
    
    df_join = df_join.withColumn(
        "data_atualizacao_gold", F.current_timestamp()
    )
    
    return (
        df_join.select(
        "ano_mes",
        "cotacao_media",
        "cotacao_minima",
        "cotacao_maxima",
        "cotacao_abertura",
        "cotacao_fechamento",
        "variacao_pct_no_mes",
        "variacao_pct_mes_anterior",
        "silver_max_atualizacao",
        "data_atualizacao_gold" 
        )
    )
    
 
def descobrir_watermark_gold(spark: SparkSession, catalog: str, gold_schema: str):
    """
    Mesmo padrão da Silver: MAX(silver_max_atualizacao) já processado na Gold.
    """
    # TODO: igual descobrir_watermark_silver, adaptado pra essa tabela/coluna
    try:
        result = spark.sql(f"SELECT MAX(silver_max_atualizacao) as watermark FROM {catalog}.{gold_schema}.cotacoes_mensais")
        data_watermark = result.collect()[0]["watermark"]
        
        return data_watermark
    
    except AnalysisException as an:
        print(f"tabela {catalog}.{gold_schema}.cotacoes, não foi criada.")
        print(f"Error:{an}")
        return None


def filtrar_meses_para_gravar(df_agregados: DataFrame, watermark) -> DataFrame:
    """
    Filtra só os meses onde silver_max_atualizacao > watermark
    (ou seja, meses que tiveram mudança desde a última execução da Gold).
    Lembrar de converter watermark pra UTC, mesmo bug que já vimos na Silver!
    """
    # TODO: se watermark is None, retorna df_agregados inteiro
    # TODO: senão, filtra com o mesmo cuidado de timezone que aplicamos em ler_incremento_bronze
    
    
    if watermark is None:
        return df_agregados
    
    else:
        watermark_utc = watermark.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
        
        return df_agregados.filter(F.col("silver_max_atualizacao") > watermark_utc)
      

def merge_gold(spark: SparkSession, df_novo: DataFrame, catalog: str, gold_schema: str) -> None:
    """
    MERGE INTO por ano_mes -- mesmo padrão do merge_silver.
    """
    tabela_destino = DeltaTable.forName(spark, f"{catalog}.{gold_schema}.cotacoes_mensais")

    (
        tabela_destino.alias("target")
        .merge(
            df_novo.alias("source"),
            "target.ano_mes = source.ano_mes"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    # TODO: argparse (--catalog, --silver-schema, --gold-schema)
    # TODO: orquestrar: calcular_agregados_mensais -> descobrir_watermark_gold ->
    #       filtrar_meses_para_gravar -> merge_gold (pular se vazio)
    parser = argparse.ArgumentParser(description="Agregação mensal - cotacoes PTAX")
    parser.add_argument("--catalog", type=str, default="prod")
    parser.add_argument("--silver-schema", type=str, default="silver_dev")
    parser.add_argument("--gold-schema", type=str, default="gold_dev")
    args = parser.parse_args()
    
    spark = get_spark_session()
    
    df_agg = calcular_agregados_mensais(spark, args.catalog, args.silver_schema)
    
    watermark = descobrir_watermark_gold(spark, args.catalog, args.gold_schema)
    
    df_add = filtrar_meses_para_gravar(df_agg, watermark)
    
    if df_add.count() > 0:
        merge_gold(spark, df_add, args.catalog, args.gold_schema)
        print("registros inseridos, gold atualizada.")
        
    else: 
        print("Nenhum registro atualizado ou inserido na gold.")


if __name__ == "__main__":
    main()

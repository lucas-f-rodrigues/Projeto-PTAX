from ptax_pipeline.spark_utils import get_spark_session

spark = get_spark_session()

comandos = [
    "ALTER TABLE prod.bronze.cotacoes_raw CLUSTER BY (data_referencia)",
    "OPTIMIZE prod.bronze.cotacoes_raw",
    "ALTER TABLE prod.silver.cotacoes CLUSTER BY (data_referencia)",
    "OPTIMIZE prod.silver.cotacoes",
    "ALTER TABLE prod.gold.cotacoes_mensais CLUSTER BY (ano_mes)",
    "OPTIMIZE prod.gold.cotacoes_mensais",
]

for comando in comandos:
    print(f"Executando: {comando}")
    spark.sql(comando)

print("Liquid Clustering aplicado nas tabelas PROD")
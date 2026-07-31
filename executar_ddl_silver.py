from ptax_pipeline.spark_utils import get_spark_session

spark = get_spark_session()

ddl = """CREATE TABLE IF NOT EXISTS prod.silver_dev.cotacoes (
    data_referencia          DATE      NOT NULL,
    cotacao_compra           DOUBLE,
    cotacao_venda            DOUBLE,
    data_hora_cotacao        TIMESTAMP,
    bronze_data_ingestao     TIMESTAMP NOT NULL,
    data_atualizacao_silver  TIMESTAMP NOT NULL
)
USING DELTA;"""


spark.sql(ddl)
print("Tabela Silver criada/confirmada com sucesso")

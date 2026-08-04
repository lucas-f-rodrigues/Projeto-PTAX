from ptax_pipeline.spark_utils import get_spark_session

spark = get_spark_session()

ddl = """CREATE TABLE IF NOT EXISTS prod.gold.cotacoes_mensais (
    ano_mes                     STRING    NOT NULL,
    cotacao_media                DOUBLE,
    cotacao_minima                DOUBLE,
    cotacao_maxima                DOUBLE,
    cotacao_abertura              DOUBLE,
    cotacao_fechamento            DOUBLE,
    variacao_pct_no_mes           DOUBLE,
    variacao_pct_mes_anterior     DOUBLE,
    silver_max_atualizacao        TIMESTAMP NOT NULL,
    data_atualizacao_gold         TIMESTAMP NOT NULL
)
USING DELTA;"""

spark.sql(ddl)
print("Tabela Gold PROD criada/confirmada com sucesso")
from ptax_pipeline.spark_utils import get_spark_session

spark = get_spark_session()

print("--- Contagem e intervalo ---")
spark.sql("SELECT COUNT(*) as total, MIN(ano_mes) as min_mes, MAX(ano_mes) as max_mes FROM prod.gold_dev.cotacoes_mensais").show()

print("--- Amostra ---")
spark.sql("SELECT * FROM prod.gold_dev.cotacoes_mensais ORDER BY ano_mes DESC LIMIT 5").show(truncate=False)

print("--- Duplicata (deveria vir vazio) ---")
spark.sql("SELECT ano_mes, COUNT(*) as qtd FROM prod.gold_dev.cotacoes_mensais GROUP BY ano_mes HAVING COUNT(*) > 1").show()
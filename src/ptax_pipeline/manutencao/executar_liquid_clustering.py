from ptax_pipeline.spark_utils import get_spark_session

spark = get_spark_session()

with open("src/ptax_pipeline/manutencao/liquid_clustering.sql", "r", encoding="utf-8") as f:
    comandos = f.read()

# Cada comando termina com ; -- separa e executa um por vez
for comando in comandos.split(";"):
    comando = comando.strip()
    if comando:
        print(f"Executando: {comando[:80]}...")
        spark.sql(comando)

print("Liquid Clustering aplicado com sucesso nas 3 tabelas")
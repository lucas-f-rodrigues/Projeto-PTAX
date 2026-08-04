# src/ptax_pipeline/spark_utils.py

import os


def get_spark_session():
    """
    Retorna uma SparkSession, detectando automaticamente o contexto de execução:
    - Dentro de um cluster Databricks (job real) -> SparkSession nativa
    - Local (Databricks Connect, só teste manual) -> DatabricksSession remota

    A detecção usa a variável de ambiente DATABRICKS_RUNTIME_VERSION, que só
    existe quando o código está rodando de fato dentro de um cluster Databricks.
    """
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        from pyspark.sql import SparkSession
        return SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession
        return DatabricksSession.builder.getOrCreate()
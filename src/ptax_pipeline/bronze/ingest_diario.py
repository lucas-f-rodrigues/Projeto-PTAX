# src/ptax_pipeline/bronze/ingest_diario.py

import argparse
import uuid
from datetime import date, timedelta
from zoneinfo import ZoneInfo
from datetime import datetime

from ptax_pipeline.spark_utils import get_spark_session
from ptax_pipeline.bronze.api_client import buscar_cotacoes_periodo
from ptax_pipeline.bronze.ingest_historico import gerar_calendario, montar_linhas_bronze, gravar_bronze


def descobrir_data_inicial(spark, catalog: str, schema: str, dias_fallback: int = 7) -> date:
    """
    Descobre a partir de qual data buscar, consultando o MAX(data_referencia)
    já gravado na tabela Bronze.

    TODO 1: rodar spark.sql(f"SELECT MAX(data_referencia) as ultima_data FROM {catalog}.{schema}.cotacoes_raw")
    TODO 2: extrair o valor (dica: .collect()[0]["ultima_data"])
    TODO 3: se a tabela estiver vazia (ultima_data é None) -> usar date.today() - timedelta(days=dias_fallback)
            como fallback de segurança
    TODO 4: se tiver valor -> retornar ultima_data + timedelta(days=1)
    """
    result = spark.sql(f"SELECT MAX(data_referencia) as ultima_data FROM {catalog}.{schema}.cotacoes_raw")
    data_ultima_exec = result.collect()[0]["ultima_data"]
    if data_ultima_exec is not None:
        return data_ultima_exec + timedelta(days=1)
    else:
        return datetime.now(ZoneInfo("America/Sao_Paulo")).date() - timedelta(days=dias_fallback)
        
    


def main():
    # TODO: argparse com --catalog, --bronze-schema (mesmo padrão do ingest_historico)
    # TODO: spark = get_spark_session()
    # TODO: data_inicial = descobrir_data_inicial(spark, args.catalog, args.bronze_schema)
    # TODO: data_final = date.today()
    # TODO: if data_inicial > data_final: nada a fazer, sair (job já está em dia)
    # TODO: cotacoes = buscar_cotacoes_periodo(data_inicial, data_final)  <- direto, sem loop de anos
    # TODO: calendario = gerar_calendario(data_inicial, data_final)
    # TODO: df = montar_linhas_bronze(spark, cotacoes, calendario, str(uuid.uuid4()))
    # TODO: gravar_bronze(spark, df, args.catalog, args.bronze_schema, data_inicial, data_final)
    
    parser = argparse.ArgumentParser(description="Carga Incremental diaria cotações PTAX")
    parser.add_argument("--catalog", type=str, default="prod")
    parser.add_argument("--bronze-schema", type=str, default="bronze_dev")
    args = parser.parse_args()
    
    spark = get_spark_session()
    
    data_inicial = descobrir_data_inicial(spark, args.catalog, args.bronze_schema)
    data_final = datetime.now(ZoneInfo("America/Sao_Paulo")).date()
    
    if data_inicial > data_final:
        print(f"Extração do dia {data_final} já foi salva.")
        return
    
    cotacoes = buscar_cotacoes_periodo(data_inicial, data_final)
    calendario = gerar_calendario(data_inicial, data_final)
    df = montar_linhas_bronze(spark, cotacoes, calendario, str(uuid.uuid4()))
    
    gravar_bronze(spark, df, args.catalog, args.bronze_schema, data_inicial, data_final)



if __name__ == "__main__":
    main()
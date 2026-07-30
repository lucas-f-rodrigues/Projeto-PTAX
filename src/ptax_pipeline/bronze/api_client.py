# src/ptax_pipeline/bronze/api_client.py

import requests
from datetime import date, datetime
from time import sleep

BASE_URL = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/CotacaoDolarPeriodo(dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"

MAX_TENTATIVAS = 3
ESPERA_ENTRE_TENTATIVAS_SEGUNDOS = 30  # TODO: você decide se quer backoff exponencial ou fixo


def _formatar_data_ptax(d: date) -> str:
    """
    Converte um objeto date para o formato MM-DD-AAAA exigido pela API.
    TODO: implementar usando strftime.
    """
    return d.strftime("%m-%d-%Y")


def buscar_cotacoes_periodo(data_inicial: date, data_final: date) -> list[dict]:
    """
    Busca cotações PTAX para um intervalo de datas usando CotacaoDolarPeriodo.

    Regras já mapeadas na exploração da API:
    - A API já filtra fins de semana/feriados sozinha (não retorna esses dias).
    - Resposta vem no formato {"value": [...]}; pode vir vazio.
    - Sem necessidade de paginação testada até 1 ano; mesmo assim, considere
      logar um aviso se o volume vier suspeito (ex: > 366 registros).

    Comportamento esperado em caso de falha:
    - Até MAX_TENTATIVAS tentativas em caso de erro de rede/timeout/HTTP 5xx.
    - Espera ESPERA_ENTRE_TENTATIVAS_SEGUNDOS entre tentativas.
    - Se esgotar as tentativas, levanta a exceção (não engole o erro).

    Args:
        data_inicial: primeira data do intervalo (inclusive)
        data_final: última data do intervalo (inclusive)

    Returns:
        Lista de dicionários, cada um representando um item do campo "value"
        da resposta da API (pode ser lista vazia se não houver pregão no período).

    Raises:
        requests.exceptions.RequestException: se todas as tentativas falharem.
    """
    # TODO 1: montar os params (@dataInicial, @dataFinalCotacao, $format=json)
    #         usando _formatar_data_ptax()
    # TODO 2: loop de tentativas (for ou while, até MAX_TENTATIVAS)
    # TODO 3: dentro do loop: requests.get(..., params=..., timeout=...)
    # TODO 4: response.raise_for_status() -- isso já trata HTTP 4xx/5xx como exceção
    # TODO 5: se sucesso, retornar response.json()["value"]
    # TODO 6: se exceção de rede, esperar e tentar de novo (exceto na última tentativa,
    #         aí relança a exceção)
    
    tentativas = 1
    data_inicial_format = _formatar_data_ptax(data_inicial)
    data_final_format = _formatar_data_ptax(data_final)
    
    url_get = BASE_URL + f"?@dataInicial='{data_inicial_format}'&@dataFinalCotacao='{data_final_format}'&$format=json"
    while True:
        try:
            data = requests.get(url=url_get, timeout=10)
            
            data.raise_for_status()
            
            return data.json()["value"]

        except (requests.exceptions.HTTPError, requests.exceptions.RequestException) as err:
            print(f"Erro HTTP encontrado: {err}")
            tentativas += 1
            
            if tentativas > MAX_TENTATIVAS:
                print("Número máximo de tentativas atingido. Travando execução.")
                raise err
            
            sleep(ESPERA_ENTRE_TENTATIVAS_SEGUNDOS)
            
            


# testar_cotacao_hoje.py

import requests
from datetime import date

hoje = date.today()
data_formatada = hoje.strftime("%m-%d-%Y")

url = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/CotacaoDolarDia(dataCotacao=@dataCotacao)"
params = {
    "@dataCotacao": f"'{data_formatada}'",
    "$format": "json",
}

print(f"Consultando cotação para: {hoje} (formato API: {data_formatada})")
response = requests.get(url, params=params, timeout=30)

print(f"Status HTTP: {response.status_code}")
print(f"URL final: {response.url}")
print(f"Resposta:")
print(response.json())
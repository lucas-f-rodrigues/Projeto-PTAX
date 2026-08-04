from datetime import date
from ptax_pipeline.bronze.api_client import _formatar_data_ptax
from ptax_pipeline.bronze.api_client import buscar_cotacoes_periodo



def test_formatar_data_ptax_formato_correto():
    resultado = _formatar_data_ptax(date(2026, 7, 1))
    assert resultado == "07-01-2026"


def test_formatar_data_ptax_dia_e_mes_com_zero_a_esquerda():
    resultado = _formatar_data_ptax(date(2026, 1, 5))
    assert resultado == "01-05-2026"
    

def test_buscar_cotacoes_periodo_sucesso(mocker):
    # Monta uma resposta falsa, no mesmo formato que a API real devolveria
    resposta_falsa = mocker.Mock()
    resposta_falsa.json.return_value = {
        "value": [
            {"cotacaoCompra": 5.19, "cotacaoVenda": 5.20, "dataHoraCotacao": "2026-07-01 13:11:18.000"}
        ]
    }
    resposta_falsa.raise_for_status.return_value = None

    # Substitui requests.get pela versão falsa, só durante esse teste
    mocker.patch("ptax_pipeline.bronze.api_client.requests.get", return_value=resposta_falsa)

    resultado = buscar_cotacoes_periodo(date(2026, 7, 1), date(2026, 7, 1))

    assert len(resultado) == 1
    assert resultado[0]["cotacaoCompra"] == 5.19


def test_buscar_cotacoes_periodo_lista_vazia(mocker):
    # Simula o caso de fim de semana/feriado -- API responde vazio
    resposta_falsa = mocker.Mock()
    resposta_falsa.json.return_value = {"value": []}
    resposta_falsa.raise_for_status.return_value = None

    mocker.patch("ptax_pipeline.bronze.api_client.requests.get", return_value=resposta_falsa)

    resultado = buscar_cotacoes_periodo(date(2026, 8, 1), date(2026, 8, 2))

    assert resultado == []
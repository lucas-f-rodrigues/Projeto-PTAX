# tests/bronze/test_ingest_historico.py

from datetime import date
from ptax_pipeline.bronze.ingest_historico import gerar_calendario


def test_gerar_calendario_intervalo_normal():
    resultado = gerar_calendario(date(2026, 7, 1), date(2026, 7, 10))
    assert len(resultado) == 10
    assert resultado[0] == date(2026, 7, 1)
    assert resultado[-1] == date(2026, 7, 10)


def test_gerar_calendario_um_dia_so():
    resultado = gerar_calendario(date(2026, 7, 1), date(2026, 7, 1))
    assert len(resultado) == 1
    assert resultado[0] == date(2026, 7, 1)


def test_gerar_calendario_atravessa_virada_de_ano():
    resultado = gerar_calendario(date(2025, 12, 30), date(2026, 1, 2))
    assert len(resultado) == 4
    assert resultado[0] == date(2025, 12, 30)
    assert resultado[-1] == date(2026, 1, 2)


def test_gerar_calendario_e_sequencial_sem_buracos():
    resultado = gerar_calendario(date(2026, 7, 1), date(2026, 7, 5))
    # confirma que cada data é exatamente 1 dia depois da anterior
    for i in range(1, len(resultado)):
        diferenca = (resultado[i] - resultado[i - 1]).days
        assert diferenca == 1
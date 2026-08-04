ALTER TABLE prod.bronze_dev.cotacoes_raw CLUSTER BY (data_referencia);
OPTIMIZE prod.bronze_dev.cotacoes_raw;

ALTER TABLE prod.silver_dev.cotacoes CLUSTER BY (data_referencia);
OPTIMIZE prod.silver_dev.cotacoes;

ALTER TABLE prod.gold_dev.cotacoes_mensais CLUSTER BY (ano_mes);
OPTIMIZE prod.gold_dev.cotacoes_mensais;
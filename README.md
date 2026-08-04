<<<<<<< HEAD
# Projeto-PTAX
projeto de engenharia de dados processando dados de cotações do dolar
=======
# PTAX Pipeline

Pipeline de engenharia de dados no Databricks que ingere, trata e agrega as cotações diárias do dólar (PTAX) publicadas pela API pública do Banco Central do Brasil. O projeto segue a arquitetura medalhão (bronze, silver, gold), com carga histórica desde 2016, atualização incremental diária, otimização via Liquid Clustering e orquestração como job agendado.

## Arquitetura

```
API do Banco Central (PTAX)
        |
        v
Bronze  ->  prod.bronze.cotacoes_raw
        |   dado bruto (raw_json) + metadados de ingestão
        |   inclui registro de auditoria mesmo em dias sem pregão
        v
Silver  ->  prod.silver.cotacoes
        |   dado tipado, extraído do raw_json, sem duplicatas
        |   atualizado via MERGE INTO incremental
        v
Gold    ->  prod.gold.cotacoes_mensais
            agregações mensais: média, mínima, máxima,
            variação no mês e variação em relação ao mês anterior
```

Cada camada tem uma responsabilidade única: a Bronze preserva o dado da fonte sem interpretação, a Silver garante qualidade e tipagem, e a Gold entrega o dado pronto para consumo analítico.

## Estrutura do projeto

```
ptax_pipeline/
├── databricks.yml              configuração do bundle (dev e prod)
├── pyproject.toml              pacote Python, dependências e entry points
├── resources/
│   └── ptax_pipeline.job.yml   definição do job, tasks e agendamento
├── src/ptax_pipeline/
│   ├── spark_utils.py          obtenção da SparkSession (local ou cluster)
│   ├── bronze/
│   │   ├── api_client.py       chamadas à API do Banco Central, com retry
│   │   ├── ingest_historico.py carga histórica (backfill)
│   │   └── ingest_diario.py    ingestão incremental diária
│   ├── silver/
│   │   └── transform_cotacoes.py  extração, tipagem e MERGE incremental
│   └── gold/
│       └── agrega_mensal.py    agregações mensais e MERGE incremental
└── tests/                      testes automatizados (pytest), sem dependência de cluster
```

## Como o pipeline funciona

**Bronze.** A cada execução, a task incremental descobre a última data já processada na tabela e busca da API somente o que falta, preenchendo eventuais lacunas automaticamente. Dias sem pregão (fins de semana e feriados) também geram um registro de controle, o que torna a camada auditável dia a dia.

**Silver.** Lê da Bronze apenas os dias com cotação real, extrai os campos do JSON bruto, aplica tipagem e grava por MERGE INTO, atualizando registros existentes e inserindo os novos. Um watermark baseado no horário de ingestão da Bronze garante que apenas dados novos ou corrigidos sejam reprocessados.

**Gold.** Recalcula os agregados mensais a partir da Silver e grava por MERGE INTO somente os meses que tiveram alguma mudança, evitando reprocessamento desnecessário.

**Otimização.** As três tabelas usam Liquid Clustering nas colunas mais consultadas (data de referência na Bronze e Silver, mês na Gold), permitindo leituras eficientes por período sem os problemas de particionamento tradicional.

**Orquestração.** O job roda diariamente às 14h (horário de Brasília), após o fechamento oficial do PTAX, em um cluster efêmero criado exclusivamente para a execução. As três tasks rodam em sequência, cada uma dependendo da anterior ter concluído com sucesso.

## Ambientes

O projeto usa dois targets do Databricks Asset Bundle:

- **dev**: schemas com sufixo `_dev`, usado para desenvolvimento e testes, schedule pausado por padrão.
- **prod**: schemas de produção (`bronze`, `silver`, `gold`), schedule ativo.

## Executando localmente

Testes que não usam Spark rodam sem qualquer conexão com o Databricks:

```
pytest tests/ -v
```

Testes que envolvem Spark exigem Databricks Connect configurado, apontando para um cluster clássico já em execução:

```
python -m ptax_pipeline.bronze.ingest_diario --catalog prod --bronze-schema bronze_dev
```

## Deploy

```
databricks bundle validate --profile dev
databricks bundle deploy --profile dev
databricks bundle run ptax_pipeline_diario --profile dev
```

Para promover ao ambiente de produção:

```
databricks bundle deploy --profile dev --target prod
```

## Segurança

Nenhuma credencial fica no código ou no `databricks.yml`. A autenticação usa o profile configurado na Databricks CLI, e eventuais segredos futuros devem ser armazenados em um secret scope do Databricks, nunca em texto plano no repositório. O arquivo `.env` contém apenas configuração local de desenvolvimento e está listado no `.gitignore`.
>>>>>>> master

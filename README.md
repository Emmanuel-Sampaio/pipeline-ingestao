# Pipeline de ingestão guiada pelo Data Catalog

Ingestão genérica de CSV para Parquet particionado, em que **o nome do arquivo
decide a tabela de destino** e **o Glue Data Catalog decide onde e com qual
schema o dado é gravado**.

O ganho: um único job atende N tabelas. Para ingerir uma tabela nova não se
escreve código — basta catalogá-la e nomear o arquivo de acordo.

## Arquitetura

```
HPCC (despray)
      │  m<nome_da_tabela>_i<timestamp>.csv
      ▼
Landing zone (sistema de arquivos)
      │  DataSync  (ou aws s3 cp)
      ▼
S3 — bucket auxiliar
      │  evento ObjectCreated (sufixo .csv)
      ▼
Lambda  ──────────────────┐
      │ REST API          │ start_job_run
      ▼                   │ (modo glue_direto)
Airflow DAG               │
      │ GlueJobOperator   │
      ▼                   ▼
          Job Glue (PySpark)
                 │
                 │ 1. extrai <nome_da_tabela> do nome do arquivo
                 │ 2. get_table no catálogo  -> Location + schema + partições
                 │ 3. lê o CSV com o schema do catálogo
                 │ 4. grava Parquet em <Location>/<partições>/
                 │ 5. registra a partição no catálogo
                 ▼
         S3 — datalake (tabela consultável no Athena)
```

## Nomenclatura

```
m<nome_da_tabela>_i<timestamp>.csv
│ │                │
│ │                └── carimbo de tempo da extração
│ └── nome da tabela como está catalogada
└── prefixo fixo
```

O parse usa `^m(?P<tabela>.+)_i(?P<carimbo>\d+)\.csv$`. O `.+` é guloso de
propósito: se o nome da tabela contiver `_i`, o corte acontece no **último**
`_i` seguido de dígitos, que é o carimbo.

## Decisões de projeto

**O schema vem do catálogo, não de inferência.** Ler o CSV com
`inferSchema` faz os tipos mudarem de uma carga para outra conforme o conteúdo
— uma coluna que só tinha dígitos vira `int`, e na semana seguinte vira
`string`. Usando as colunas declaradas na tabela, o contrato é estável.

**O particionamento segue o que a tabela declara.** O job lê
`PartitionKeys` do catálogo e deriva os valores da data de ingestão. Uma tabela
com `dt` recebe `dt=20261229/`; uma com `ano/mes/dia` recebe
`ano=2026/mes=12/dia=29/`. A mesma lógica serve para as duas sem `if` no código.

**Partições em formato Hive (`chave=valor`).** Gravar em uma pasta
`20261229/` simples deixa o dado no S3 mas **invisível** para o Athena: sem o
par chave=valor não há como o catálogo saber a que partição aquele diretório
corresponde. O job também registra a partição explicitamente via
`create_partition` — gravar o Parquet não basta para tornar o dado consultável.

**A Lambda não processa dados.** Ela só traduz o evento do S3 em um
disparo, repassando qual arquivo chegou. Processamento fica no Glue, onde há
Spark e onde a falha é observável.

**A validação do nome acontece antes do Glue.** A DAG rejeita arquivo fora
do padrão numa task Python de segundos, em vez de gastar o tempo mínimo de
cobrança de um job run para descobrir o mesmo erro.

## Sobre o Airflow

A Lambda tem dois modos, por variável de ambiente `MODO`:

| Modo | Comportamento | Quando usar |
|---|---|---|
| `airflow` | `POST /api/v1/dags/{id}/dagRuns` na REST API | orquestração completa, com retry e visibilidade |
| `glue_direto` | `start_job_run` no Glue | validar a ponta final sem Airflow de pé |

**MWAA (Airflow gerenciado) não é usado aqui.** Além do custo — o menor
ambiente passa de US$ 300/mês — a conta de estudos em que isto foi desenvolvido
não tem assinatura do serviço (`SubscriptionRequiredException`). Para o modo
`airflow`, o Airflow precisa estar self-hosted e alcançável pela Lambda;
rodando apenas em Docker local ele não recebe a chamada.

## Sobre o DataSync

O desenho original move o arquivo da landing zone para o S3 com DataSync. Vale
saber que o DataSync é feito para transferência **em lote e agendada** de
volumes grandes: ele tem sobrecarga por execução de tarefa e não é
event-driven. Para arquivos pequenos e avulsos, um `aws s3 cp` no fim do
despray chega ao mesmo resultado com menos peças móveis e menos latência.
DataSync passa a valer a pena quando há muitos arquivos, verificação de
integridade e retomada de transferência interrompida.

## Estrutura

```
glue/job_ingestao.py              job PySpark — o núcleo
lambda/handler.py                 S3 event -> Airflow ou Glue
airflow/dags/
  dag_ingestao_catalogo.py        DAG sob demanda, acionada por conf
infra/
  deploy.ps1                      provisionamento idempotente
  iam/*.json                      políticas com placeholders __CHAVE__
.env.example                      modelo de configuração
```

## Como rodar

```powershell
# 1. configure
cp .env.example .env    # preencha CONTA, REGIAO, buckets e DATABASE

# 2. provisione (buckets, roles, job Glue, Lambda, gatilho do S3)
.\infra\deploy.ps1

# 3. catalogue a tabela de destino, se ainda não existir,
#    com as PartitionKeys desejadas e o Location apontando para o datalake

# 4. teste
aws s3 cp exemplo.csv s3://<bucket-aux>/mclientes_i20261229120000.csv
```

Para reenviar apenas o código, sem mexer na infra:

```powershell
.\infra\deploy.ps1 -SomenteCodigo
```

## Requisitos

- AWS CLI v2 autenticada
- Glue 4.0 (Spark 3.3)
- Airflow 2.x com `apache-airflow-providers-amazon` (apenas no modo `airflow`)

## Pontos em aberto

- Não há deduplicação: reingerir o mesmo arquivo no mesmo dia acrescenta as
  linhas de novo na partição. Resolver exige chave de negócio e `MERGE`
  (Iceberg/Delta) ou sobrescrita da partição.
- Tipos complexos (`array`, `struct`, `map`) não são suportados a partir de CSV;
  o job avisa e trata a coluna como string.
- O arquivo de entrada não é movido nem arquivado após o processamento.

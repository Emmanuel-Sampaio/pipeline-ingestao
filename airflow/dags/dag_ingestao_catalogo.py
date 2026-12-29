"""
DAG de ingestao disparada sob demanda (pela Lambda, via REST API).

Nao tem agendamento: quem define o ritmo e a chegada de arquivos no bucket
auxiliar. O arquivo a processar vem no `conf` do DAG run:

    {"arquivo_s3": "s3://bucket-aux/mclientes_i20261229T101500.csv",
     "database": "estudos"}

Disparo manual equivalente, para testar sem a Lambda:

    airflow dags trigger ingestao_catalogo \
        --conf '{"arquivo_s3":"s3://bucket-aux/mclientes_i20261229.csv","database":"estudos"}'

Requer o provider: apache-airflow-providers-amazon
"""

from __future__ import annotations

import re
from datetime import timedelta

from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from airflow.models.dag import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.utils.dates import days_ago

NOME_JOB_GLUE = "ingestao-csv-parquet"
PADRAO_ARQUIVO = re.compile(r"^m(?P<tabela>.+)_i(?P<carimbo>\d+)\.csv$", re.IGNORECASE)

argumentos_padrao = {
    "owner": "dados",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ingestao_catalogo",
    description="CSV no bucket auxiliar -> Parquet particionado no location da tabela",
    default_args=argumentos_padrao,
    start_date=days_ago(1),
    schedule=None,
    catchup=False,
    max_active_runs=4,
    tags=["ingestao", "glue", "catalogo"],
) as dag:

    @task
    def validar_entrada(**contexto):
        """
        Barra arquivo fora do padrao antes de gastar um job run do Glue.

        Falhar aqui custa segundos; falhar no Glue custa o tempo minimo de
        cobranca do job.
        """
        conf = (contexto["dag_run"].conf or {}) if contexto.get("dag_run") else {}

        arquivo = conf.get("arquivo_s3")
        database = conf.get("database")
        if not arquivo or not database:
            raise AirflowFailException(
                "conf precisa conter 'arquivo_s3' e 'database'; recebido: " f"{conf!r}"
            )

        nome = arquivo.rsplit("/", 1)[-1]
        casado = PADRAO_ARQUIVO.match(nome)
        if not casado:
            raise AirflowFailException(
                f"nome fora do padrao 'm<tabela>_i<timestamp>.csv': {nome!r}"
            )

        tabela = casado.group("tabela").lower()
        print(f"arquivo={arquivo} database={database} tabela={tabela}")
        return {"arquivo_s3": arquivo, "database": database, "tabela": tabela}

    entrada = validar_entrada()

    ingerir = GlueJobOperator(
        task_id="ingerir_no_catalogo",
        job_name=NOME_JOB_GLUE,
        script_args={
            "--arquivo_s3": "{{ ti.xcom_pull(task_ids='validar_entrada')['arquivo_s3'] }}",
            "--database": "{{ ti.xcom_pull(task_ids='validar_entrada')['database'] }}",
        },
        # Espera a execucao terminar para que a falha do job reprove a task.
        wait_for_completion=True,
        verbose=True,
    )

    entrada >> ingerir

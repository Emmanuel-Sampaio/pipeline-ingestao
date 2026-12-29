"""
Lambda disparada por evento do S3 (ObjectCreated) no bucket auxiliar.

Responsabilidade unica: traduzir o evento do S3 em um disparo do pipeline,
repassando qual arquivo chegou. Ela NAO processa dados.

Dois modos, escolhidos por variavel de ambiente MODO:

    airflow      -> POST na REST API do Airflow criando um DAG run (o desenho
                    original). Exige que o Airflow esteja acessivel pela rede
                    a partir da Lambda.
    glue_direto  -> start_job_run direto no Glue, sem orquestrador. Util para
                    testar a ponta final enquanto o Airflow nao esta de pe.

Variaveis de ambiente:
    MODO                 "airflow" (padrao) ou "glue_direto"
    DATABASE_GLUE        database alvo no catalogo               (obrigatoria)
    AIRFLOW_URL          ex.: https://airflow.exemplo.com        (modo airflow)
    AIRFLOW_DAG_ID       ex.: ingestao_catalogo                  (modo airflow)
    AIRFLOW_TOKEN        token Bearer da REST API                (modo airflow)
    GLUE_JOB_NAME        nome do job                             (modo glue_direto)
"""

import json
import os
import urllib.error
import urllib.parse
import urllib.request

import boto3

TEMPO_LIMITE_SEGUNDOS = 15


def _obrigatoria(nome):
    valor = os.environ.get(nome)
    if not valor:
        raise RuntimeError(f"variavel de ambiente ausente: {nome}")
    return valor


def arquivos_do_evento(evento):
    """Extrai os pares (bucket, chave) do evento do S3, ja com URL-decode."""
    extraidos = []
    for registro in evento.get("Records", []):
        s3 = registro.get("s3", {})
        bucket = s3.get("bucket", {}).get("name")
        chave = s3.get("object", {}).get("key")
        if not bucket or not chave:
            continue
        # O S3 entrega a chave com encoding de URL: "a+b.csv" vira o nome errado
        # se nao for decodificado.
        extraidos.append((bucket, urllib.parse.unquote_plus(chave)))
    return extraidos


def disparar_airflow(arquivo_s3, database):
    """Cria um DAG run via REST API do Airflow."""
    base = _obrigatoria("AIRFLOW_URL").rstrip("/")
    dag_id = _obrigatoria("AIRFLOW_DAG_ID")
    token = _obrigatoria("AIRFLOW_TOKEN")

    url = f"{base}/api/v1/dags/{dag_id}/dagRuns"
    corpo = json.dumps(
        {"conf": {"arquivo_s3": arquivo_s3, "database": database}}
    ).encode("utf-8")

    requisicao = urllib.request.Request(
        url,
        data=corpo,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        },
    )

    try:
        with urllib.request.urlopen(requisicao, timeout=TEMPO_LIMITE_SEGUNDOS) as resposta:
            retorno = json.loads(resposta.read() or b"{}")
            return {"dag_run_id": retorno.get("dag_run_id"), "status": resposta.status}
    except urllib.error.HTTPError as erro:
        detalhe = erro.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Airflow respondeu {erro.code}: {detalhe}") from erro


def disparar_glue(arquivo_s3, database):
    """Executa o job do Glue diretamente, sem orquestrador."""
    nome_job = _obrigatoria("GLUE_JOB_NAME")
    glue = boto3.client("glue")
    execucao = glue.start_job_run(
        JobName=nome_job,
        Arguments={"--arquivo_s3": arquivo_s3, "--database": database},
    )
    return {"job_run_id": execucao["JobRunId"]}


def lambda_handler(evento, contexto):
    database = _obrigatoria("DATABASE_GLUE")
    modo = os.environ.get("MODO", "airflow").lower()

    arquivos = arquivos_do_evento(evento)
    if not arquivos:
        print("[aviso] evento sem objetos do S3, nada a fazer")
        return {"processados": 0}

    resultados = []
    for bucket, chave in arquivos:
        if not chave.lower().endswith(".csv"):
            print(f"[info] ignorando nao-CSV: {chave}")
            continue

        arquivo_s3 = f"s3://{bucket}/{chave}"
        print(f"[info] disparando modo={modo} para {arquivo_s3}")

        if modo == "glue_direto":
            resultado = disparar_glue(arquivo_s3, database)
        else:
            resultado = disparar_airflow(arquivo_s3, database)

        print(f"[info] disparado: {resultado}")
        resultados.append({"arquivo": arquivo_s3, **resultado})

    return {"processados": len(resultados), "detalhes": resultados}

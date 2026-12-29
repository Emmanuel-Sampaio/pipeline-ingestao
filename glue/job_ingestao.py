"""
Job Glue: ingestao generica de CSV para Parquet, guiada pelo Glue Data Catalog.

A ideia central: o NOME DO ARQUIVO diz qual e a tabela de destino, e o CATALOGO
diz onde essa tabela mora e qual e o seu schema. Com isso um unico job atende
N tabelas sem precisar de alteracao a cada nova tabela.

    Entrada : s3://<bucket-auxiliar>/m<nome_da_tabela>_i<timestamp>.csv
    Saida   : <Location da tabela no catalogo>/<particoes>/parte-*.parquet

Argumentos do job:
    --database       database no Glue Catalog onde a tabela e procurada
    --arquivo_s3     URI completa do CSV de entrada
    --separador      (opcional) delimitador do CSV, padrao ","
    --tem_cabecalho  (opcional) "true" ou "false", padrao "true"
"""

import re
import sys
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from botocore.exceptions import ClientError
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# m<tabela>_i<timestamp>.csv
# O .+ e guloso de proposito: se o nome da tabela contiver "_i", o corte
# acontece no ULTIMO "_i" seguido de digitos, que e o carimbo de tempo.
PADRAO_ARQUIVO = re.compile(r"^m(?P<tabela>.+)_i(?P<carimbo>\d+)\.csv$", re.IGNORECASE)


def partes_do_nome(chave_s3):
    """Extrai (tabela, carimbo) do nome do arquivo. Falha alto se nao casar."""
    nome = chave_s3.rsplit("/", 1)[-1]
    casado = PADRAO_ARQUIVO.match(nome)
    if not casado:
        raise ValueError(
            f"Nome fora do padrao esperado 'm<tabela>_i<timestamp>.csv': {nome!r}"
        )
    return casado.group("tabela").lower(), casado.group("carimbo")


def tipo_spark(tipo_hive):
    """Converte um tipo do catalogo (Hive) para o tipo Spark equivalente."""
    t = tipo_hive.strip().lower()

    if t.startswith("decimal"):
        casado = re.match(r"decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)", t)
        if casado:
            return DecimalType(int(casado.group(1)), int(casado.group(2)))
        return DecimalType(38, 18)

    if t.startswith(("varchar", "char")):
        return StringType()

    equivalentes = {
        "string": StringType(),
        "int": IntegerType(),
        "integer": IntegerType(),
        "smallint": IntegerType(),
        "tinyint": IntegerType(),
        "bigint": LongType(),
        "long": LongType(),
        "double": DoubleType(),
        "float": FloatType(),
        "boolean": BooleanType(),
        "date": DateType(),
        "timestamp": TimestampType(),
    }
    if t not in equivalentes:
        # Tipos complexos (array, struct, map) nao sao suportados a partir de CSV.
        print(f"[aviso] tipo '{tipo_hive}' nao mapeado, lendo como string")
    return equivalentes.get(t, StringType())


def schema_do_catalogo(colunas):
    """Monta o StructType a partir das colunas declaradas na tabela."""
    return StructType(
        [StructField(c["Name"], tipo_spark(c["Type"]), True) for c in colunas]
    )


def valores_das_particoes(chaves, momento):
    """
    Resolve o valor de cada chave de particao a partir da data de ingestao.

    Suporta os esquemas mais comuns: uma coluna unica (dt/data) ou a decomposicao
    em ano/mes/dia. O job respeita o que a TABELA declara, entao a mesma logica
    serve para tabelas particionadas de formas diferentes.
    """
    disponiveis = {
        "dt": momento.strftime("%Y%m%d"),
        "data": momento.strftime("%Y%m%d"),
        "data_ingestao": momento.strftime("%Y%m%d"),
        "dt_ingestao": momento.strftime("%Y%m%d"),
        "ano": momento.strftime("%Y"),
        "year": momento.strftime("%Y"),
        "mes": momento.strftime("%m"),
        "month": momento.strftime("%m"),
        "dia": momento.strftime("%d"),
        "day": momento.strftime("%d"),
        "hora": momento.strftime("%H"),
    }

    resolvidas = {}
    for chave in chaves:
        nome = chave.lower()
        if nome not in disponiveis:
            raise ValueError(
                f"Chave de particao '{chave}' nao e derivavel da data de ingestao. "
                f"Chaves suportadas: {sorted(disponiveis)}"
            )
        resolvidas[chave] = disponiveis[nome]
    return resolvidas


def registrar_particao(glue, database, tabela, descritor, chaves, valores):
    """
    Cria a particao no catalogo apontando para o subdiretorio recem escrito.

    Escrever o Parquet no S3 NAO torna o dado consultavel: sem esta etapa, o
    Athena nao enxerga a particao nova.
    """
    if not chaves:
        return "tabela sem particoes, nada a registrar"

    sufixo = "/".join(f"{k}={valores[k]}" for k in chaves)
    local_particao = f"{descritor['Location'].rstrip('/')}/{sufixo}"

    descritor_particao = dict(descritor)
    descritor_particao["Location"] = local_particao

    try:
        glue.create_partition(
            DatabaseName=database,
            TableName=tabela,
            PartitionInput={
                "Values": [valores[k] for k in chaves],
                "StorageDescriptor": descritor_particao,
            },
        )
        return f"particao registrada: {sufixo}"
    except ClientError as erro:
        if erro.response["Error"]["Code"] == "AlreadyExistsException":
            # Reingestao do mesmo dia: a particao ja existe e isso e esperado.
            return f"particao ja existia: {sufixo}"
        raise


def main():
    argumentos = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "database", "arquivo_s3"],
    )
    # Opcionais precisam de tratamento separado: getResolvedOptions falha se
    # um argumento declarado nao for passado.
    separador = _opcional("separador", ",")
    tem_cabecalho = _opcional("tem_cabecalho", "true").lower() == "true"

    database = argumentos["database"]
    arquivo_s3 = argumentos["arquivo_s3"]

    contexto_spark = SparkContext()
    contexto_glue = GlueContext(contexto_spark)
    spark = contexto_glue.spark_session
    job = Job(contexto_glue)
    job.init(argumentos["JOB_NAME"], argumentos)

    tabela, carimbo = partes_do_nome(arquivo_s3)
    print(f"[info] arquivo={arquivo_s3}")
    print(f"[info] tabela destino='{tabela}' carimbo='{carimbo}'")

    glue = boto3.client("glue")
    try:
        resposta = glue.get_table(DatabaseName=database, Name=tabela)
    except ClientError as erro:
        if erro.response["Error"]["Code"] == "EntityNotFoundException":
            raise SystemExit(
                f"Tabela '{tabela}' nao existe no database '{database}'. "
                "O nome do arquivo precisa corresponder a uma tabela ja catalogada."
            )
        raise

    definicao = resposta["Table"]
    descritor = definicao["StorageDescriptor"]
    destino = descritor["Location"].rstrip("/")
    chaves = [k["Name"] for k in definicao.get("PartitionKeys") or []]

    print(f"[info] location da tabela: {destino}")
    print(f"[info] chaves de particao : {chaves or '(nenhuma)'}")

    # O schema vem do catalogo, nao de inferencia: evita que os tipos mudem
    # de uma carga para outra so porque o conteudo do CSV mudou.
    schema = schema_do_catalogo(descritor["Columns"])

    dados = (
        spark.read.option("header", "true" if tem_cabecalho else "false")
        .option("sep", separador)
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(arquivo_s3)
    )

    momento = datetime.now(timezone.utc)
    valores = valores_das_particoes(chaves, momento)
    for chave, valor in valores.items():
        dados = dados.withColumn(chave, F.lit(valor))

    total = dados.count()
    print(f"[info] linhas lidas: {total}")
    if total == 0:
        print("[aviso] arquivo sem linhas, nada sera escrito")
        job.commit()
        return

    escrita = dados.write.mode("append").format("parquet")
    if chaves:
        escrita = escrita.partitionBy(*chaves)
    escrita.save(destino)
    print(f"[info] parquet gravado em {destino}")

    print(f"[info] {registrar_particao(glue, database, tabela, descritor, chaves, valores)}")
    job.commit()


def _opcional(nome, padrao):
    """Le um argumento opcional de sys.argv sem quebrar quando ele nao vem."""
    marcador = f"--{nome}"
    if marcador in sys.argv:
        indice = sys.argv.index(marcador)
        if indice + 1 < len(sys.argv):
            return sys.argv[indice + 1]
    return padrao


if __name__ == "__main__":
    main()

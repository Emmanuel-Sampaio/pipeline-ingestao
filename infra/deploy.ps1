<#
    Provisiona o pipeline inteiro a partir do .env na raiz do projeto.

    O script e idempotente: rodar de novo atualiza o que mudou em vez de
    falhar por "ja existe".

    Uso:
        .\infra\deploy.ps1              # cria/atualiza tudo
        .\infra\deploy.ps1 -SomenteCodigo   # so reenvia job Glue + Lambda
#>
[CmdletBinding()]
param(
    [switch]$SomenteCodigo
)

$ErrorActionPreference = 'Stop'
$raiz = Split-Path $PSScriptRoot -Parent

# ---------------------------------------------------------------- configuracao
$caminhoEnv = Join-Path $raiz '.env'
if (-not (Test-Path $caminhoEnv)) {
    throw "Arquivo .env nao encontrado. Copie .env.example para .env e preencha."
}

$cfg = @{}
Get-Content $caminhoEnv | ForEach-Object {
    $linha = $_.Trim()
    if ($linha -and -not $linha.StartsWith('#') -and $linha.Contains('=')) {
        $partes = $linha.Split('=', 2)
        $cfg[$partes[0].Trim()] = $partes[1].Trim()
    }
}

foreach ($obrigatoria in @('CONTA', 'REGIAO', 'BUCKET_AUX', 'BUCKET_DATALAKE',
        'BUCKET_ARTEFATOS', 'DATABASE', 'GLUE_JOB_NAME', 'GLUE_ROLE_NAME',
        'LAMBDA_NAME', 'LAMBDA_ROLE_NAME', 'MODO')) {
    if (-not $cfg[$obrigatoria]) { throw "Falta a chave '$obrigatoria' no .env" }
}

$env:AWS_DEFAULT_REGION = $cfg.REGIAO

function Escrever($texto) { Write-Host "==> $texto" -ForegroundColor Cyan }

# Substitui os placeholders __X__ de um JSON de politica e grava num temporario.
function Renderizar($arquivoOrigem) {
    $conteudo = Get-Content $arquivoOrigem -Raw
    foreach ($chave in $cfg.Keys) {
        $conteudo = $conteudo.Replace("__${chave}__", $cfg[$chave])
    }
    $destino = Join-Path $env:TEMP ("render-" + (Split-Path $arquivoOrigem -Leaf))
    Set-Content -Path $destino -Value $conteudo -Encoding ascii
    return $destino
}

function Garantir-Bucket($nome) {
    aws s3api head-bucket --bucket $nome 2>$null
    if ($LASTEXITCODE -ne 0) {
        Escrever "criando bucket s3://$nome"
        if ($cfg.REGIAO -eq 'us-east-1') {
            aws s3api create-bucket --bucket $nome | Out-Null
        }
        else {
            aws s3api create-bucket --bucket $nome `
                --create-bucket-configuration "LocationConstraint=$($cfg.REGIAO)" | Out-Null
        }
        # Bloquear acesso publico e o padrao seguro para bucket de dados.
        aws s3api put-public-access-block --bucket $nome --public-access-block-configuration `
            'BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true' | Out-Null
    }
    else { Escrever "bucket s3://$nome ja existe" }
}

function Garantir-Role($nomeRole, $arquivoTrust, $arquivoPolitica, $nomePolitica) {
    aws iam get-role --role-name $nomeRole 2>$null | Out-Null
    if ($LASTEXITCODE -ne 0) {
        Escrever "criando role $nomeRole"
        aws iam create-role --role-name $nomeRole `
            --assume-role-policy-document "file://$(Renderizar $arquivoTrust)" | Out-Null
    }
    else { Escrever "role $nomeRole ja existe" }

    Escrever "aplicando politica $nomePolitica em $nomeRole"
    aws iam put-role-policy --role-name $nomeRole --policy-name $nomePolitica `
        --policy-document "file://$(Renderizar $arquivoPolitica)" | Out-Null
}

# ------------------------------------------------------------------ execucao
if (-not $SomenteCodigo) {
    Escrever 'BUCKETS'
    Garantir-Bucket $cfg.BUCKET_AUX
    Garantir-Bucket $cfg.BUCKET_DATALAKE
    Garantir-Bucket $cfg.BUCKET_ARTEFATOS

    Escrever 'IAM'
    Garantir-Role $cfg.GLUE_ROLE_NAME `
        (Join-Path $PSScriptRoot 'iam\glue-trust.json') `
        (Join-Path $PSScriptRoot 'iam\glue-policy.json') 'ingestao-glue'
    Garantir-Role $cfg.LAMBDA_ROLE_NAME `
        (Join-Path $PSScriptRoot 'iam\lambda-trust.json') `
        (Join-Path $PSScriptRoot 'iam\lambda-policy.json') 'ingestao-lambda'

    # A propagacao do IAM nao e instantanea; criar o job logo apos a role
    # costuma falhar com "role nao pode ser assumida".
    Escrever 'aguardando propagacao do IAM (15s)'
    Start-Sleep -Seconds 15
}

Escrever 'SCRIPT DO JOB GLUE'
$scriptS3 = "s3://$($cfg.BUCKET_ARTEFATOS)/scripts/job_ingestao.py"
aws s3 cp (Join-Path $raiz 'glue\job_ingestao.py') $scriptS3 | Out-Null
Escrever "enviado para $scriptS3"

Escrever 'JOB GLUE'
$roleGlueArn = "arn:aws:iam::$($cfg.CONTA):role/$($cfg.GLUE_ROLE_NAME)"
$comandoJob = "Name=glueetl,ScriptLocation=$scriptS3,PythonVersion=3"
$argsPadrao = "{`"--database`":`"$($cfg.DATABASE)`",`"--enable-metrics`":`"true`",`"--job-language`":`"python`"}"

aws glue get-job --job-name $cfg.GLUE_JOB_NAME 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Escrever "criando job $($cfg.GLUE_JOB_NAME)"
    aws glue create-job --name $cfg.GLUE_JOB_NAME --role $roleGlueArn `
        --command $comandoJob --default-arguments $argsPadrao `
        --glue-version '4.0' --number-of-workers 2 --worker-type 'G.1X' `
        --max-retries 0 --timeout 20 | Out-Null
}
else {
    Escrever "atualizando job $($cfg.GLUE_JOB_NAME)"
    $update = "Role=$roleGlueArn,Command={Name=glueetl,ScriptLocation=$scriptS3,PythonVersion=3},GlueVersion=4.0,NumberOfWorkers=2,WorkerType=G.1X,MaxRetries=0,Timeout=20"
    aws glue update-job --job-name $cfg.GLUE_JOB_NAME --job-update $update | Out-Null
}

Escrever 'LAMBDA'
$pacote = Join-Path $env:TEMP 'lambda-ingestao.zip'
if (Test-Path $pacote) { Remove-Item $pacote -Force }
Compress-Archive -Path (Join-Path $raiz 'lambda\handler.py') -DestinationPath $pacote

$roleLambdaArn = "arn:aws:iam::$($cfg.CONTA):role/$($cfg.LAMBDA_ROLE_NAME)"
$variaveis = "MODO=$($cfg.MODO),DATABASE_GLUE=$($cfg.DATABASE),GLUE_JOB_NAME=$($cfg.GLUE_JOB_NAME)"
if ($cfg.MODO -eq 'airflow') {
    $variaveis += ",AIRFLOW_URL=$($cfg.AIRFLOW_URL),AIRFLOW_DAG_ID=$($cfg.AIRFLOW_DAG_ID),AIRFLOW_TOKEN=$($cfg.AIRFLOW_TOKEN)"
}

aws lambda get-function --function-name $cfg.LAMBDA_NAME 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Escrever "criando lambda $($cfg.LAMBDA_NAME)"
    aws lambda create-function --function-name $cfg.LAMBDA_NAME `
        --runtime python3.12 --handler handler.lambda_handler `
        --role $roleLambdaArn --zip-file "fileb://$pacote" `
        --timeout 30 --memory-size 256 `
        --environment "Variables={$variaveis}" | Out-Null
}
else {
    Escrever "atualizando lambda $($cfg.LAMBDA_NAME)"
    aws lambda update-function-code --function-name $cfg.LAMBDA_NAME `
        --zip-file "fileb://$pacote" | Out-Null
    aws lambda wait function-updated --function-name $cfg.LAMBDA_NAME
    aws lambda update-function-configuration --function-name $cfg.LAMBDA_NAME `
        --environment "Variables={$variaveis}" | Out-Null
}

if (-not $SomenteCodigo) {
    Escrever 'GATILHO S3 -> LAMBDA'
    $idPermissao = 'permitir-invocacao-do-s3'
    aws lambda add-permission --function-name $cfg.LAMBDA_NAME `
        --statement-id $idPermissao --action 'lambda:InvokeFunction' `
        --principal s3.amazonaws.com `
        --source-arn "arn:aws:s3:::$($cfg.BUCKET_AUX)" `
        --source-account $cfg.CONTA 2>$null | Out-Null

    $lambdaArn = aws lambda get-function --function-name $cfg.LAMBDA_NAME `
        --query 'Configuration.FunctionArn' --output text
    $notificacao = @{
        LambdaFunctionConfigurations = @(
            @{
                Id                = 'csv-na-landing'
                LambdaFunctionArn = $lambdaArn
                Events            = @('s3:ObjectCreated:*')
                Filter            = @{ Key = @{ FilterRules = @(@{ Name = 'suffix'; Value = '.csv' }) } }
            }
        )
    } | ConvertTo-Json -Depth 10

    $arquivoNotificacao = Join-Path $env:TEMP 'notificacao-s3.json'
    Set-Content -Path $arquivoNotificacao -Value $notificacao -Encoding ascii
    aws s3api put-bucket-notification-configuration --bucket $cfg.BUCKET_AUX `
        --notification-configuration "file://$arquivoNotificacao" | Out-Null
    Remove-Item $arquivoNotificacao -Force
    Escrever "gatilho configurado em s3://$($cfg.BUCKET_AUX) (sufixo .csv)"
}

Write-Host ''
Write-Host 'Deploy concluido.' -ForegroundColor Green
Write-Host "Teste com:  aws s3 cp exemplo.csv s3://$($cfg.BUCKET_AUX)/mminha_tabela_i$(Get-Date -Format 'yyyyMMddHHmmss').csv"

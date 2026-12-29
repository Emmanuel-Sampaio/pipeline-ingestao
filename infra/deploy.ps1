<#
    Provisions the whole pipeline from the .env file at the project root.

    The script is idempotent: running it again updates what changed instead of
    failing with "already exists".

    Usage:
        .\infra\deploy.ps1            # create/update everything
        .\infra\deploy.ps1 -CodeOnly  # re-upload Glue job + Lambda only
#>
[CmdletBinding()]
param(
    [switch]$CodeOnly
)

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent

# --------------------------------------------------------------- configuration
$envPath = Join-Path $root '.env'
if (-not (Test-Path $envPath)) {
    throw ".env not found. Copy .env.example to .env and fill it in."
}

$cfg = @{}
Get-Content $envPath | ForEach-Object {
    $line = $_.Trim()
    if ($line -and -not $line.StartsWith('#') -and $line.Contains('=')) {
        $parts = $line.Split('=', 2)
        $cfg[$parts[0].Trim()] = $parts[1].Trim()
    }
}

foreach ($required in @('ACCOUNT', 'REGION', 'AUX_BUCKET', 'DATALAKE_BUCKET',
        'ARTIFACTS_BUCKET', 'DATABASE', 'GLUE_JOB_NAME', 'GLUE_ROLE_NAME',
        'LAMBDA_NAME', 'LAMBDA_ROLE_NAME', 'MODE')) {
    if (-not $cfg[$required]) { throw "missing key '$required' in .env" }
}

# Several files landing at once each trigger their own run. With the Glue
# default of 1, the extra runs are refused with ConcurrentRunsExceededException
# and are lost once the Lambda's async retries are exhausted.
if (-not $cfg.MAX_CONCURRENT_RUNS) { $cfg.MAX_CONCURRENT_RUNS = '4' }

$env:AWS_DEFAULT_REGION = $cfg.REGION

function Say($text) { Write-Host "==> $text" -ForegroundColor Cyan }

<#
    Runs an aws command purely to check whether a resource exists, returning
    $true when the exit code is 0.

    On Windows PowerShell 5.1 any line a native executable writes to stderr is
    turned into a NativeCommandError while $ErrorActionPreference = 'Stop'.
    Since "does not exist" is exactly the case that writes to stderr, the
    preference has to be relaxed here -- without this the probe aborts the run.
#>
function Test-Resource([scriptblock]$block) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        & $block 2>$null | Out-Null
        return ($LASTEXITCODE -eq 0)
    }
    finally { $ErrorActionPreference = $previous }
}

# Replaces the __KEY__ placeholders of a policy document and writes a temp file.
function Render($sourceFile) {
    $content = Get-Content $sourceFile -Raw
    foreach ($key in $cfg.Keys) {
        $content = $content.Replace("__${key}__", $cfg[$key])
    }
    $target = Join-Path $env:TEMP ("render-" + (Split-Path $sourceFile -Leaf))
    Set-Content -Path $target -Value $content -Encoding ascii
    return $target
}

function Ensure-Bucket($name) {
    if (-not (Test-Resource { aws s3api head-bucket --bucket $name })) {
        Say "creating bucket s3://$name"
        if ($cfg.REGION -eq 'us-east-1') {
            aws s3api create-bucket --bucket $name | Out-Null
        }
        else {
            aws s3api create-bucket --bucket $name `
                --create-bucket-configuration "LocationConstraint=$($cfg.REGION)" | Out-Null
        }
        # Blocking public access is the safe default for a data bucket.
        aws s3api put-public-access-block --bucket $name --public-access-block-configuration `
            'BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true' | Out-Null
    }
    else { Say "bucket s3://$name already exists" }
}

function Ensure-Role($roleName, $trustFile, $policyFile, $policyName) {
    if (-not (Test-Resource { aws iam get-role --role-name $roleName })) {
        Say "creating role $roleName"
        aws iam create-role --role-name $roleName `
            --assume-role-policy-document "file://$(Render $trustFile)" | Out-Null
    }
    else { Say "role $roleName already exists" }

    Say "applying policy $policyName to $roleName"
    aws iam put-role-policy --role-name $roleName --policy-name $policyName `
        --policy-document "file://$(Render $policyFile)" | Out-Null
}

# -------------------------------------------------------------------- execution
if (-not $CodeOnly) {
    Say 'BUCKETS'
    Ensure-Bucket $cfg.AUX_BUCKET
    Ensure-Bucket $cfg.DATALAKE_BUCKET
    Ensure-Bucket $cfg.ARTIFACTS_BUCKET

    Say 'IAM'
    Ensure-Role $cfg.GLUE_ROLE_NAME `
        (Join-Path $PSScriptRoot 'iam\glue-trust.json') `
        (Join-Path $PSScriptRoot 'iam\glue-policy.json') 'ingestion-glue'
    Ensure-Role $cfg.LAMBDA_ROLE_NAME `
        (Join-Path $PSScriptRoot 'iam\lambda-trust.json') `
        (Join-Path $PSScriptRoot 'iam\lambda-policy.json') 'ingestion-lambda'

    # IAM propagation is not instantaneous; creating the job right after the role
    # usually fails with "role cannot be assumed".
    Say 'waiting for IAM propagation (15s)'
    Start-Sleep -Seconds 15
}

Say 'GLUE JOB SCRIPT'
$scriptS3 = "s3://$($cfg.ARTIFACTS_BUCKET)/scripts/ingestion_job.py"
aws s3 cp (Join-Path $root 'glue\ingestion_job.py') $scriptS3 | Out-Null
Say "uploaded to $scriptS3"

Say 'GLUE JOB'
$glueRoleArn = "arn:aws:iam::$($cfg.ACCOUNT):role/$($cfg.GLUE_ROLE_NAME)"
$jobCommand = "Name=glueetl,ScriptLocation=$scriptS3,PythonVersion=3"

# JSON goes through a file: passed inline, PowerShell strips the double quotes
# and the aws CLI receives {--database:estudos}, which is not valid JSON.
$defaultArgsFile = Join-Path $env:TEMP 'glue-default-args.json'
@{
    '--database'       = $cfg.DATABASE
    '--enable-metrics' = 'true'
    '--job-language'   = 'python'
} | ConvertTo-Json -Compress | Set-Content -Path $defaultArgsFile -Encoding ascii

if (-not (Test-Resource { aws glue get-job --job-name $cfg.GLUE_JOB_NAME })) {
    Say "creating job $($cfg.GLUE_JOB_NAME)"
    aws glue create-job --name $cfg.GLUE_JOB_NAME --role $glueRoleArn `
        --command $jobCommand --default-arguments "file://$defaultArgsFile" `
        --glue-version '4.0' --number-of-workers 2 --worker-type 'G.1X' `
        --execution-property "MaxConcurrentRuns=$($cfg.MAX_CONCURRENT_RUNS)" `
        --max-retries 0 --timeout 20 | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "failed to create the Glue job" }
}
else {
    Say "updating job $($cfg.GLUE_JOB_NAME)"
    $update = "Role=$glueRoleArn,Command={Name=glueetl,ScriptLocation=$scriptS3,PythonVersion=3},GlueVersion=4.0,NumberOfWorkers=2,WorkerType=G.1X,MaxRetries=0,Timeout=20,ExecutionProperty={MaxConcurrentRuns=$($cfg.MAX_CONCURRENT_RUNS)}"
    aws glue update-job --job-name $cfg.GLUE_JOB_NAME --job-update $update | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "failed to update the Glue job" }
}

Say 'LAMBDA'
$package = Join-Path $env:TEMP 'ingestion-lambda.zip'
if (Test-Path $package) { Remove-Item $package -Force }
Compress-Archive -Path (Join-Path $root 'lambda\handler.py') -DestinationPath $package

$lambdaRoleArn = "arn:aws:iam::$($cfg.ACCOUNT):role/$($cfg.LAMBDA_ROLE_NAME)"
$variables = "MODE=$($cfg.MODE),GLUE_DATABASE=$($cfg.DATABASE),GLUE_JOB_NAME=$($cfg.GLUE_JOB_NAME)"
if ($cfg.MODE -eq 'airflow') {
    $variables += ",AIRFLOW_URL=$($cfg.AIRFLOW_URL),AIRFLOW_DAG_ID=$($cfg.AIRFLOW_DAG_ID),AIRFLOW_TOKEN=$($cfg.AIRFLOW_TOKEN)"
}

if (-not (Test-Resource { aws lambda get-function --function-name $cfg.LAMBDA_NAME })) {
    Say "creating lambda $($cfg.LAMBDA_NAME)"
    aws lambda create-function --function-name $cfg.LAMBDA_NAME `
        --runtime python3.12 --handler handler.lambda_handler `
        --role $lambdaRoleArn --zip-file "fileb://$package" `
        --timeout 30 --memory-size 256 `
        --environment "Variables={$variables}" | Out-Null
}
else {
    Say "updating lambda $($cfg.LAMBDA_NAME)"
    aws lambda update-function-code --function-name $cfg.LAMBDA_NAME `
        --zip-file "fileb://$package" | Out-Null
    aws lambda wait function-updated --function-name $cfg.LAMBDA_NAME
    aws lambda update-function-configuration --function-name $cfg.LAMBDA_NAME `
        --environment "Variables={$variables}" | Out-Null
}

if (-not $CodeOnly) {
    Say 'S3 -> LAMBDA TRIGGER'
    # Re-running the deploy finds the permission already there: the error is
    # expected and ignored.
    $statementId = 'allow-invoke-from-s3'
    Test-Resource {
        aws lambda add-permission --function-name $cfg.LAMBDA_NAME `
            --statement-id $statementId --action 'lambda:InvokeFunction' `
            --principal s3.amazonaws.com `
            --source-arn "arn:aws:s3:::$($cfg.AUX_BUCKET)" `
            --source-account $cfg.ACCOUNT
    } | Out-Null

    $lambdaArn = aws lambda get-function --function-name $cfg.LAMBDA_NAME `
        --query 'Configuration.FunctionArn' --output text
    $notification = @{
        LambdaFunctionConfigurations = @(
            @{
                Id                = 'csv-landed'
                LambdaFunctionArn = $lambdaArn
                Events            = @('s3:ObjectCreated:*')
                Filter            = @{ Key = @{ FilterRules = @(@{ Name = 'suffix'; Value = '.csv' }) } }
            }
        )
    } | ConvertTo-Json -Depth 10

    $notificationFile = Join-Path $env:TEMP 's3-notification.json'
    Set-Content -Path $notificationFile -Value $notification -Encoding ascii
    aws s3api put-bucket-notification-configuration --bucket $cfg.AUX_BUCKET `
        --notification-configuration "file://$notificationFile" | Out-Null
    Remove-Item $notificationFile -Force
    Say "trigger configured on s3://$($cfg.AUX_BUCKET) (.csv suffix)"
}

Write-Host ''
Write-Host 'Deploy complete.' -ForegroundColor Green
Write-Host "Try it:  aws s3 cp sample.csv s3://$($cfg.AUX_BUCKET)/mmytable_i$(Get-Date -Format 'yyyyMMddHHmmss').csv"

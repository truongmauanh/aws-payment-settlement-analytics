# Trigger the payment & settlement analytics pipeline once and show the result.
#
# Usage:
#   .\platform\run.ps1 -Profile student
#   .\platform\run.ps1 -Profile student -NoWait
[CmdletBinding()]
param(
  [string]$Profile = "student",
  [string]$Region = "ap-southeast-2",
  [string]$StateMachine = "payment-analytics-pipeline",
  [string]$Bucket = "de-finance-platform-mauanh-2026",
  [switch]$NoWait
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "..\scripts\lib.ps1")

$script:AWS_PROFILE_NAME = $Profile
$script:AWS_REGION = $Region

Require-AwsCli

$sfnArn = Invoke-Aws stepfunctions list-state-machines `
  --query "stateMachines[?name=='$StateMachine'].stateMachineArn" --output text
if (Test-Empty $sfnArn) {
  Die "State machine '$StateMachine' not found. Run .\platform\deploy.ps1 first."
}

$runId = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$executionName = "manual-$runId"
$tmp = New-TempDir
try {
  $startInput = @{
    stateMachineArn = $sfnArn
    name = $executionName
    input = (@{ run_id = $runId } | ConvertTo-Json -Compress)
  } | ConvertTo-Json -Depth 10
  $startFile = Join-Path $tmp "start.json"
  Write-LfFile -Path $startFile -Text $startInput

  $executionArn = Invoke-Aws stepfunctions start-execution `
    --cli-input-json "file://$startFile" --query 'executionArn' --output text

  Log-Step "Pipeline started"
  Log-Info "Execution : $executionName"
  Log-Info "ARN       : $executionArn"
  Log-Info "run_id    : $runId"

  if (-not $NoWait) {
    Log-Step "Waiting for the execution"
    $status = ""
    for ($i = 0; $i -lt 240; $i++) {
      $status = Invoke-Aws stepfunctions describe-execution `
        --execution-arn $executionArn --query 'status' --output text
      if ($status -in @("SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED")) { break }
      Start-Sleep -Seconds 10
    }
    if ($status -eq "SUCCEEDED") {
      Log-Ok "Execution succeeded"
    } else {
      $errText = Invoke-Aws stepfunctions describe-execution --execution-arn $executionArn --query 'error' --output text
      $cause = Invoke-Aws stepfunctions describe-execution --execution-arn $executionArn --query 'cause' --output text
      Log-Error "Execution ended with $status"
      if (-not (Test-Empty $errText)) { Log-Error "Error: $errText" }
      if (-not (Test-Empty $cause)) { Log-Error "Cause: $cause" }
      exit 1
    }
  }

  Log-Step "Latest run manifest"
  $manifest = Invoke-AwsSafe s3 cp "s3://$Bucket/_control/latest.json" - --only-show-errors
  if ($manifest.Ok) {
    Write-Host (($manifest.Out | Where-Object { $_ -ne "" }) -join "`n")
  } else {
    Log-Warn "No manifest yet at s3://$Bucket/_control/latest.json"
  }

  Log-Step "Latest data-quality report"
  $dq = Invoke-AwsSafe s3 cp "s3://$Bucket/_dq/latest.json" - --only-show-errors
  if ($dq.Ok) {
    Write-Host (($dq.Out | Where-Object { $_ -ne "" }) -join "`n")
  } else {
    Log-Warn "No DQ report yet at s3://$Bucket/_dq/latest.json"
  }

  Write-Host ""
  Log-Info "Query the result in Athena: workgroup 'payment-analytics', database 'payment_analytics'."
  Log-Info "Start with: SELECT * FROM payment_analytics.v_dashboard_daily ORDER BY dt DESC;"
}
finally {
  Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
}

# Remove the payment & settlement analytics platform resources.
#
# This does NOT touch the source simulator (EC2, source bucket, source IAM role).
# Use ..\destroy.ps1 for the source setup.
#
# Usage:
#   .\platform\destroy.ps1 -Profile student
#   .\platform\destroy.ps1 -Profile student -DeleteData -Force
[CmdletBinding()]
param(
  [string]$Profile = "student",
  [string]$Region = "ap-southeast-2",
  [string]$Bucket = "de-finance-platform-mauanh-2026",
  [string]$SourceEnv = "",
  [switch]$DeleteData,
  [switch]$Force
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "..\scripts\lib.ps1")

$script:AWS_PROFILE_NAME = $Profile
$script:AWS_REGION = $Region

Require-AwsCli

$GLUE_ROLE     = "payment-analytics-glue-role"
$SFN_ROLE      = "payment-analytics-sfn-role"
$EVENTS_ROLE   = "payment-analytics-events-role"
$GLUE_CONN     = "payment-analytics-db"
$GLUE_SG_NAME  = "payment-analytics-glue-sg"
$MERCHANT_JOB  = "payment-analytics-merchant-snapshot"
$BUILD_JOB     = "payment-analytics-build"
$SFN_NAME      = "payment-analytics-pipeline"
$RULE_NAME     = "payment-analytics-schedule"
$ATHENA_WG     = "payment-analytics"
$ATHENA_DB     = "payment_analytics"

if (-not $Force) {
  Write-Host "This will delete the payment analytics Glue jobs, Step Functions state machine,"
  Write-Host "EventBridge rule, Athena workgroup/database, IAM roles and Glue connection."
  if ($DeleteData) { Write-Host "It will also delete pipeline data under s3://$Bucket/." }
  Write-Host "The source simulator and the bucket itself are kept."
  $answer = Read-Host "Type 'yes' to continue"
  if ($answer -ne "yes") {
    Log-Warn "Cancelled"
    return
  }
}

$envPath = if ($SourceEnv) { $SourceEnv } else { Join-Path (Split-Path $PSScriptRoot -Parent) ".source_env" }
$EC2_ID = Read-EnvValue $envPath "EC2_INSTANCE_ID"

$ec2 = $null
if (-not (Test-Empty $EC2_ID)) {
  $ec2Info = Invoke-AwsSafe ec2 describe-instances --instance-ids $EC2_ID `
    --query 'Reservations[0].Instances[0].{Vpc:VpcId,Sg:SecurityGroups[0].GroupId}' --output json
  if ($ec2Info.Ok -and -not (Test-Empty $ec2Info.Out)) {
    $ec2 = $ec2Info.Out | ConvertFrom-Json
  }
}

Log-Step "EventBridge rule"
$targets = Invoke-AwsSafe events list-targets-by-rule --rule $RULE_NAME
if ($targets.Ok) {
  $ids = Invoke-Aws events list-targets-by-rule --rule $RULE_NAME --query 'Targets[].Id' --output text
  if (-not (Test-Empty $ids)) {
    $idList = @($ids -split '\s+' | Where-Object { $_ -ne "" })
    Invoke-AwsSafe events remove-targets --rule $RULE_NAME --ids @idList | Out-Null
  }
  Invoke-AwsSafe events delete-rule --name $RULE_NAME | Out-Null
  Log-Ok "Deleted rule $RULE_NAME"
} else {
  Log-Info "Rule $RULE_NAME not found"
}

Log-Step "Step Functions"
$sfnArn = Invoke-AwsSafe stepfunctions list-state-machines `
  --query "stateMachines[?name=='$SFN_NAME'].stateMachineArn" --output text
if ($sfnArn.Ok -and -not (Test-Empty $sfnArn.Out)) {
  Invoke-AwsSafe stepfunctions delete-state-machine --state-machine-arn $sfnArn.Out | Out-Null
  Log-Ok "Deleted state machine $SFN_NAME"
} else {
  Log-Info "State machine $SFN_NAME not found"
}

Log-Step "Glue jobs"
foreach ($job in @($MERCHANT_JOB, $BUILD_JOB)) {
  $r = Invoke-AwsSafe glue get-job --job-name $job
  if ($r.Ok) {
    Invoke-AwsSafe glue delete-job --job-name $job | Out-Null
    Log-Ok "Deleted Glue job $job"
  } else {
    Log-Info "Glue job $job not found"
  }
}

Log-Step "Glue connection and security group"
$conn = Invoke-AwsSafe glue get-connection --name $GLUE_CONN
if ($conn.Ok) {
  Invoke-AwsSafe glue delete-connection --connection-name $GLUE_CONN | Out-Null
  Log-Ok "Deleted Glue connection $GLUE_CONN"
} else {
  Log-Info "Glue connection $GLUE_CONN not found"
}

$glueSg = ""
if ($ec2) {
  $glueSg = Find-SecurityGroup -Name $GLUE_SG_NAME -VpcId $ec2.Vpc
} else {
  $glueSg = Invoke-AwsSafe ec2 describe-security-groups `
    --filters "Name=group-name,Values=$GLUE_SG_NAME" `
    --query 'SecurityGroups[0].GroupId' --output text
  if ($glueSg.Ok) { $glueSg = $glueSg.Out } else { $glueSg = "" }
}
if (-not (Test-Empty $glueSg)) {
  if ($ec2 -and -not (Test-Empty $ec2.Sg)) {
    Invoke-AwsSafe ec2 revoke-security-group-ingress --group-id $ec2.Sg `
      --ip-permissions "IpProtocol=tcp,FromPort=5432,ToPort=5432,UserIdGroupPairs=[{GroupId=$glueSg}]" | Out-Null
  }
  Start-Sleep -Seconds 10
  $r = Invoke-AwsSafe ec2 delete-security-group --group-id $glueSg
  if ($r.Ok) {
    Log-Ok "Deleted security group $GLUE_SG_NAME ($glueSg)"
  } else {
    Log-Warn "Could not delete security group $glueSg yet (a Glue network interface may still exist). $($r.Err)"
  }
} else {
  Log-Info "Security group $GLUE_SG_NAME not found"
}

Log-Step "S3 gateway endpoint"
$endpointIds = Invoke-AwsSafe ec2 describe-vpc-endpoints `
  --filters "Name=tag:Project,Values=payment-analytics" "Name=service-name,Values=com.amazonaws.$Region.s3" `
  --query 'VpcEndpoints[].VpcEndpointId' --output text
if ($endpointIds.Ok -and -not (Test-Empty $endpointIds.Out)) {
  $idList = @($endpointIds.Out -split '\s+' | Where-Object { $_ -ne "" })
  Invoke-AwsSafe ec2 delete-vpc-endpoints --vpc-endpoint-ids @idList | Out-Null
  Log-Ok "Deleted S3 gateway endpoint(s): $($idList -join ', ')"
} else {
  Log-Info "No tagged S3 gateway endpoint found"
}

Log-Step "Athena database and workgroup"
$wg = Invoke-AwsSafe athena get-work-group --work-group $ATHENA_WG
if ($wg.Ok) {
  $tmp = New-TempDir
  try {
    $queryId = Invoke-AwsSafe athena start-query-execution `
      --query-string "DROP DATABASE IF EXISTS $ATHENA_DB CASCADE" `
      --work-group $ATHENA_WG `
      --query 'QueryExecutionId' --output text
    if ($queryId.Ok -and -not (Test-Empty $queryId.Out)) {
      $state = ""
      for ($i = 0; $i -lt 60; $i++) {
        $state = Invoke-Aws athena get-query-execution --query-execution-id $queryId.Out --query 'QueryExecution.Status.State' --output text
        if ($state -in @("SUCCEEDED", "FAILED", "CANCELLED")) { break }
        Start-Sleep -Seconds 2
      }
      if ($state -eq "SUCCEEDED") {
        Log-Ok "Dropped Athena database $ATHENA_DB"
      } else {
        Log-Warn "DROP DATABASE ended with $state; delete the tables manually if needed."
      }
    }
  }
  finally {
    Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
  }
  Invoke-AwsSafe athena delete-work-group --work-group $ATHENA_WG --recursive | Out-Null
  Log-Ok "Deleted Athena workgroup $ATHENA_WG"
} else {
  Log-Info "Athena workgroup $ATHENA_WG not found"
}

Log-Step "IAM roles"
foreach ($role in @($GLUE_ROLE, $SFN_ROLE, $EVENTS_ROLE)) {
  $r = Invoke-AwsSafe iam get-role --role-name $role
  if (-not $r.Ok) {
    Log-Info "IAM role $role not found"
    continue
  }
  Invoke-AwsSafe iam detach-role-policy --role-name $role `
    --policy-arn "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole" | Out-Null
  $policies = Invoke-AwsSafe iam list-role-policies --role-name $role --query 'PolicyNames[]' --output text
  if ($policies.Ok -and -not (Test-Empty $policies.Out)) {
    foreach ($policy in @($policies.Out -split '\s+' | Where-Object { $_ -ne "" })) {
      Invoke-AwsSafe iam delete-role-policy --role-name $role --policy-name $policy | Out-Null
    }
  }
  $r = Invoke-AwsSafe iam delete-role --role-name $role
  if ($r.Ok) {
    Log-Ok "Deleted IAM role $role"
  } else {
    Log-Warn "Could not delete IAM role $role. $($r.Err)"
  }
}

if ($DeleteData) {
  Log-Step "Pipeline data in s3://$Bucket"
  foreach ($prefix in @("silver/", "gold/", "quarantine/", "reference/", "_dq/", "_control/", "_deploy/", "athena-results/")) {
    Invoke-AwsSafe s3 rm "s3://$Bucket/$prefix" --recursive | Out-Null
    Log-Ok "Removed s3://$Bucket/$prefix"
  }
} else {
  Log-Info "Pipeline data kept in s3://$Bucket (use -DeleteData to remove it)."
}

Write-Host ""
Log-Ok "Platform resources removed. The bucket and source simulator were not touched."

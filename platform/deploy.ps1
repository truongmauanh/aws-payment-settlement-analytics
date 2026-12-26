# Deploy the payment & settlement analytics data platform.
#
# Creates/updates:
#   - S3 gateway endpoint (so Glue jobs in the VPC can read/write S3)
#   - Glue security group + Glue JDBC connection to the source PostgreSQL
#   - IAM roles for Glue, Step Functions and EventBridge
#   - Glue jobs (merchant snapshot + build analytics)
#   - Athena workgroup, database, tables and views
#   - Step Functions state machine + EventBridge schedule
#
# Usage:
#   .\platform\deploy.ps1 -Profile student -Bucket de-finance-platform-mauanh-2026
#   .\platform\deploy.ps1 -Profile student -Bucket ... -NoSchedule
#   .\platform\deploy.ps1 -Profile student -Bucket ... -SkipRun
[CmdletBinding()]
param(
  [string]$Profile = "student",
  [string]$Bucket = "de-finance-platform-mauanh-2026",
  [string]$Region = "ap-southeast-2",
  [string]$SourceEnv = "",
  [string]$Schedule = "rate(30 minutes)",
  [switch]$NoSchedule,
  [switch]$SkipRun
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "..\scripts\lib.ps1")

$script:AWS_PROFILE_NAME = $Profile
$script:AWS_REGION = $Region

Require-AwsCli
$ACCOUNT_ID = Invoke-Aws sts get-caller-identity --query Account --output text

$bucketRegion = Invoke-Aws s3api get-bucket-location --bucket $Bucket --query 'LocationConstraint' --output text
if (Test-Empty $bucketRegion) { $bucketRegion = "us-east-1" }
if ($bucketRegion -ne $Region) {
  Die "Bucket '$Bucket' is in '$bucketRegion', but -Region is '$Region'. Use the bucket region."
}

$envPath = if ($SourceEnv) { $SourceEnv } else { Join-Path (Split-Path $PSScriptRoot -Parent) ".source_env" }
if (-not (Test-Path -LiteralPath $envPath)) {
  Die "Source environment file not found: $envPath. Run .\setup.ps1 first."
}

$SOURCE_BUCKET = Read-EnvValue $envPath "S3_BUCKET"
$DB_NAME       = Read-EnvValue $envPath "RDS_DATABASE"
$DB_USER       = Read-EnvValue $envPath "RDS_USERNAME"
$DB_PASSWORD   = Read-EnvValue $envPath "RDS_PASSWORD"
$EC2_ID        = Read-EnvValue $envPath "EC2_INSTANCE_ID"

if (Test-Empty $SOURCE_BUCKET) { Die "S3_BUCKET is missing from $envPath" }
if (Test-Empty $DB_NAME)       { Die "RDS_DATABASE is missing from $envPath" }
if (Test-Empty $DB_USER)       { Die "RDS_USERNAME is missing from $envPath" }
if (Test-Empty $DB_PASSWORD)   { Die "RDS_PASSWORD is missing from $envPath" }
if (Test-Empty $EC2_ID)        { Die "EC2_INSTANCE_ID is missing from $envPath" }

$GLUE_ROLE        = "payment-analytics-glue-role"
$SFN_ROLE         = "payment-analytics-sfn-role"
$EVENTS_ROLE      = "payment-analytics-events-role"
$GLUE_CONN        = "payment-analytics-db"
$GLUE_SG_NAME     = "payment-analytics-glue-sg"
$MERCHANT_JOB     = "payment-analytics-merchant-snapshot"
$BUILD_JOB        = "payment-analytics-build"
$SFN_NAME         = "payment-analytics-pipeline"
$RULE_NAME        = "payment-analytics-schedule"
$ATHENA_WG        = "payment-analytics"
$ATHENA_DB        = "payment_analytics"

Log-Step "Source environment"
Log-Info "Source bucket : $SOURCE_BUCKET"
Log-Info "Platform bucket: $Bucket"
Log-Info "EC2 instance  : $EC2_ID"

$ec2 = Invoke-Aws ec2 describe-instances --instance-ids $EC2_ID `
  --query 'Reservations[0].Instances[0].{PrivateIp:PrivateIpAddress,Subnet:SubnetId,AZ:Placement.AvailabilityZone,State:State.Name,Vpc:VpcId,Sg:SecurityGroups[0].GroupId}' `
  --output json | ConvertFrom-Json
if ($ec2.State -ne "running") {
  Log-Warn "EC2 $EC2_ID is '$($ec2.State)'. The merchant snapshot job will fail until it is running."
}
Log-Info "DB endpoint   : $($ec2.PrivateIp):5432/$DB_NAME (private IP, sslmode=require)"

$tmp = New-TempDir
try {
  # -------------------------------------------------------------------------
  # S3 gateway endpoint
  # -------------------------------------------------------------------------
  Log-Step "S3 gateway endpoint"
  $endpointIds = Invoke-Aws ec2 describe-vpc-endpoints `
    --filters "Name=vpc-id,Values=$($ec2.Vpc)" "Name=service-name,Values=com.amazonaws.$Region.s3" "Name=vpc-endpoint-state,Values=available,pending" `
    --query 'VpcEndpoints[].VpcEndpointId' --output text
  if (Test-Empty $endpointIds) {
    $rtb = Invoke-Aws ec2 describe-route-tables `
      --filters "Name=association.subnet-id,Values=$($ec2.Subnet)" `
      --query 'RouteTables[0].RouteTableId' --output text
    if (Test-Empty $rtb) {
      $rtb = Invoke-Aws ec2 describe-route-tables `
        --filters "Name=vpc-id,Values=$($ec2.Vpc)" "Name=association.main,Values=true" `
        --query 'RouteTables[0].RouteTableId' --output text
    }
    Invoke-Aws ec2 create-vpc-endpoint `
      --vpc-id $ec2.Vpc --service-name "com.amazonaws.$Region.s3" `
      --route-table-ids $rtb --vpc-endpoint-type Gateway `
      --tag-specifications "ResourceType=vpc-endpoint,Tags=[{Key=Name,Value=payment-analytics-s3-endpoint},{Key=Project,Value=payment-analytics}]" | Out-Null
    Log-Ok "Created S3 gateway endpoint in $($ec2.Vpc)"
  } else {
    Log-Ok "S3 gateway endpoint already exists ($endpointIds)"
  }

  # -------------------------------------------------------------------------
  # Glue security group + JDBC connection
  # -------------------------------------------------------------------------
  Log-Step "Glue security group and JDBC connection"
  $glueSg = Find-SecurityGroup -Name $GLUE_SG_NAME -VpcId $ec2.Vpc
  if (Test-Empty $glueSg) {
    $glueSg = Invoke-Aws ec2 create-security-group `
      --group-name $GLUE_SG_NAME `
      --description "Payment analytics Glue jobs (egress only)" `
      --vpc-id $ec2.Vpc `
      --tag-specifications "ResourceType=security-group,Tags=[{Key=Name,Value=$GLUE_SG_NAME},{Key=Project,Value=payment-analytics}]" `
      --query 'GroupId' --output text
    Log-Ok "Created security group $GLUE_SG_NAME ($glueSg)"
  } else {
    Log-Ok "Security group already exists: $GLUE_SG_NAME ($glueSg)"
  }
  Invoke-AwsSafe ec2 authorize-security-group-egress --group-id $glueSg --ip-permissions "IpProtocol=-1" | Out-Null
  Invoke-AwsSafe ec2 authorize-security-group-ingress --group-id $glueSg --ip-permissions "IpProtocol=-1,UserIdGroupPairs=[{GroupId=$glueSg}]" | Out-Null
  Invoke-AwsSafe ec2 authorize-security-group-ingress --group-id $ec2.Sg --ip-permissions "IpProtocol=tcp,FromPort=5432,ToPort=5432,UserIdGroupPairs=[{GroupId=$glueSg}]" | Out-Null

  $connInput = @{
    Name = $GLUE_CONN
    Description = "Source PostgreSQL merchant_master on the generator EC2"
    ConnectionType = "JDBC"
    ConnectionProperties = @{
      JDBC_CONNECTION_URL = "jdbc:postgresql://$($ec2.PrivateIp):5432/${DB_NAME}?sslmode=require"
      USERNAME = $DB_USER
      PASSWORD = $DB_PASSWORD
    }
    PhysicalConnectionRequirements = @{
      SubnetId = $ec2.Subnet
      SecurityGroupIdList = @($glueSg)
      AvailabilityZone = $ec2.AZ
    }
  }
  $connCreateFile = Join-Path $tmp "glue-connection-create.json"
  $connUpdateFile = Join-Path $tmp "glue-connection-update.json"
  Write-LfFile -Path $connCreateFile -Text (@{ ConnectionInput = $connInput } | ConvertTo-Json -Depth 10)
  Write-LfFile -Path $connUpdateFile -Text (@{ Name = $GLUE_CONN; ConnectionInput = $connInput } | ConvertTo-Json -Depth 10)

  $connExists = Invoke-AwsSafe glue get-connection --name $GLUE_CONN
  if ($connExists.Ok) {
    Invoke-Aws glue update-connection --cli-input-json "file://$connUpdateFile" | Out-Null
    Log-Ok "Updated Glue connection $GLUE_CONN"
  } else {
    Invoke-Aws glue create-connection --cli-input-json "file://$connCreateFile" | Out-Null
    Log-Ok "Created Glue connection $GLUE_CONN"
  }

  # -------------------------------------------------------------------------
  # IAM roles
  # -------------------------------------------------------------------------
  Log-Step "IAM roles"

  function Ensure-Role {
    param([string]$Name, [string]$TrustJson)
    $existing = Invoke-AwsSafe iam get-role --role-name $Name
    if (-not $existing.Ok) {
      $trustFile = Join-Path $tmp ("trust-" + $Name + ".json")
      Write-LfFile -Path $trustFile -Text $TrustJson
      Invoke-Aws iam create-role --role-name $Name --assume-role-policy-document "file://$trustFile" | Out-Null
      Log-Ok "Created IAM role $Name"
    } else {
      Log-Ok "IAM role already exists: $Name"
    }
    return (Invoke-Aws iam get-role --role-name $Name --query 'Role.Arn' --output text)
  }

  function Put-RolePolicy {
    param([string]$RoleName, [string]$PolicyName, [string]$PolicyJson)
    $file = Join-Path $tmp ("policy-" + $PolicyName + ".json")
    Write-LfFile -Path $file -Text $PolicyJson
    Invoke-Aws iam put-role-policy --role-name $RoleName --policy-name $PolicyName --policy-document "file://$file" | Out-Null
    Log-Ok "Applied inline policy $PolicyName to $RoleName"
  }

  $glueTrust = '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  $glueRoleArn = Ensure-Role -Name $GLUE_ROLE -TrustJson $glueTrust
  Invoke-Aws iam attach-role-policy --role-name $GLUE_ROLE --policy-arn "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole" | Out-Null

  $gluePolicy = @{
    Version = "2012-10-17"
    Statement = @(
      @{
        Effect = "Allow"
        Action = @("s3:ListBucket", "s3:GetBucketLocation")
        Resource = @("arn:aws:s3:::$SOURCE_BUCKET", "arn:aws:s3:::$Bucket")
      },
      @{
        Effect = "Allow"
        Action = @("s3:GetObject")
        Resource = @("arn:aws:s3:::$SOURCE_BUCKET/raw/*")
      },
      @{
        Effect = "Allow"
        Action = @("s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload")
        Resource = @("arn:aws:s3:::$Bucket/*")
      },
      @{
        Effect = "Allow"
        Action = @("glue:GetConnection", "glue:GetConnections")
        Resource = @("*")
      },
      @{
        Effect = "Allow"
        Action = @("logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents")
        Resource = @("arn:aws:logs:$($Region):$($ACCOUNT_ID):log-group:/aws-glue/*")
      },
      @{
        Effect = "Allow"
        Action = @(
          "ec2:CreateNetworkInterface", "ec2:DescribeNetworkInterfaces",
          "ec2:DeleteNetworkInterface", "ec2:DescribeVpcAttribute",
          "ec2:DescribeSubnets", "ec2:DescribeSecurityGroups",
          "ec2:DescribeRouteTables", "ec2:CreateTags"
        )
        Resource = @("*")
      }
    )
  } | ConvertTo-Json -Depth 10
  Put-RolePolicy -RoleName $GLUE_ROLE -PolicyName "payment-analytics-glue-access" -PolicyJson $gluePolicy

  $sfnTrust = '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"states.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  $sfnRoleArn = Ensure-Role -Name $SFN_ROLE -TrustJson $sfnTrust
  $sfnPolicy = @{
    Version = "2012-10-17"
    Statement = @(
      @{
        Effect = "Allow"
        Action = @("glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun", "glue:GetJob")
        Resource = @("*")
      }
    )
  } | ConvertTo-Json -Depth 10
  Put-RolePolicy -RoleName $SFN_ROLE -PolicyName "payment-analytics-sfn-glue" -PolicyJson $sfnPolicy

  $eventsTrust = '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"events.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  $eventsRoleArn = Ensure-Role -Name $EVENTS_ROLE -TrustJson $eventsTrust

  # -------------------------------------------------------------------------
  # Glue scripts + jobs
  # -------------------------------------------------------------------------
  Log-Step "Glue scripts and jobs"
  $glueScriptPrefix = "s3://$Bucket/_deploy/glue"
  Invoke-Aws s3 cp (Join-Path $PSScriptRoot "glue\merchant_snapshot.py") "$glueScriptPrefix/merchant_snapshot.py" --no-progress | Out-Null
  Invoke-Aws s3 cp (Join-Path $PSScriptRoot "glue\build_analytics.py") "$glueScriptPrefix/build_analytics.py" --no-progress | Out-Null
  Log-Ok "Uploaded Glue scripts to $glueScriptPrefix"

  function Ensure-GlueJob {
    param([string]$Name, [hashtable]$Job)
    $createFile = Join-Path $tmp ("job-create-" + $Name + ".json")
    $updateFile = Join-Path $tmp ("job-update-" + $Name + ".json")
    $create = @{ Name = $Name } + $Job
    $update = @{ JobName = $Name; JobUpdate = $Job }
    Write-LfFile -Path $createFile -Text ($create | ConvertTo-Json -Depth 12)
    Write-LfFile -Path $updateFile -Text ($update | ConvertTo-Json -Depth 12)
    $existing = Invoke-AwsSafe glue get-job --job-name $Name
    if ($existing.Ok) {
      Invoke-Aws glue update-job --cli-input-json "file://$updateFile" | Out-Null
      Log-Ok "Updated Glue job $Name"
    } else {
      Invoke-Aws glue create-job --cli-input-json "file://$createFile" | Out-Null
      Log-Ok "Created Glue job $Name"
    }
  }

  $commonArguments = @{
    "--job-language" = "python"
    "--job-bookmark-option" = "job-bookmark-disable"
    "--enable-metrics" = ""
    "--enable-continuous-cloudwatch-log" = "true"
    "--source_bucket" = $SOURCE_BUCKET
    "--platform_bucket" = $Bucket
    "--run_id" = "manual"
    "--TempDir" = "s3://$Bucket/_deploy/tmp/"
  }

  $merchantJob = @{
    Role = $glueRoleArn
    ExecutionProperty = @{ MaxConcurrentRuns = 1 }
    Command = @{
      Name = "glueetl"
      ScriptLocation = "$glueScriptPrefix/merchant_snapshot.py"
      PythonVersion = "3"
    }
    DefaultArguments = $commonArguments + @{ "--glue_connection" = $GLUE_CONN; "--db_name" = $DB_NAME }
    MaxRetries = 0
    Timeout = 15
    WorkerType = "G.1X"
    NumberOfWorkers = 2
    GlueVersion = "4.0"
    Connections = @{ Connections = @($GLUE_CONN) }
  }
  Ensure-GlueJob -Name $MERCHANT_JOB -Job $merchantJob

  $buildJob = @{
    Role = $glueRoleArn
    ExecutionProperty = @{ MaxConcurrentRuns = 1 }
    Command = @{
      Name = "glueetl"
      ScriptLocation = "$glueScriptPrefix/build_analytics.py"
      PythonVersion = "3"
    }
    DefaultArguments = $commonArguments
    MaxRetries = 0
    Timeout = 30
    WorkerType = "G.1X"
    NumberOfWorkers = 2
    GlueVersion = "4.0"
  }
  Ensure-GlueJob -Name $BUILD_JOB -Job $buildJob

  # -------------------------------------------------------------------------
  # Athena workgroup, database, tables and views
  # -------------------------------------------------------------------------
  Log-Step "Athena"
  $wgExists = Invoke-AwsSafe athena get-work-group --work-group $ATHENA_WG
  if (-not $wgExists.Ok) {
    $wg = @{
      Name = $ATHENA_WG
      Description = "Payment analytics workgroup"
      Configuration = @{
        ResultConfiguration = @{ OutputLocation = "s3://$Bucket/athena-results/" }
        EnforceWorkGroupConfiguration = $true
        PublishCloudWatchMetricsEnabled = $true
      }
    }
    $wgFile = Join-Path $tmp "athena-workgroup.json"
    Write-LfFile -Path $wgFile -Text ($wg | ConvertTo-Json -Depth 10)
    Invoke-Aws athena create-work-group --cli-input-json "file://$wgFile" | Out-Null
    Log-Ok "Created Athena workgroup $ATHENA_WG"
  } else {
    Log-Ok "Athena workgroup already exists: $ATHENA_WG"
  }

  function Invoke-AthenaQuery {
    param([string]$Sql, [string]$Database = "")
    $cliArgs = @("athena", "start-query-execution", "--query-string", $Sql, "--work-group", $ATHENA_WG)
    if ($Database) { $cliArgs += @("--query-execution-context", "Database=$Database") }
    $queryId = Invoke-Aws @cliArgs --query 'QueryExecutionId' --output text
    $state = ""
    for ($i = 0; $i -lt 150; $i++) {
      $state = Invoke-Aws athena get-query-execution --query-execution-id $queryId --query 'QueryExecution.Status.State' --output text
      if ($state -in @("SUCCEEDED", "FAILED", "CANCELLED")) { break }
      Start-Sleep -Seconds 2
    }
    if ($state -ne "SUCCEEDED") {
      $reason = Invoke-Aws athena get-query-execution --query-execution-id $queryId --query 'QueryExecution.Status.StateChangeReason' --output text
      Die "Athena query failed ($state): $reason`nSQL: $Sql"
    }
  }

  Invoke-AthenaQuery -Sql "CREATE DATABASE IF NOT EXISTS $ATHENA_DB"
  $sqlPath = Join-Path $PSScriptRoot "athena\create_tables.sql"
  $sql = [IO.File]::ReadAllText($sqlPath).Replace("__BUCKET__", $Bucket)
  $sql = [regex]::Replace($sql, '(?m)^\s*--.*$', '')
  $statements = @($sql -split ";" | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne "" })
  foreach ($statement in $statements) {
    Invoke-AthenaQuery -Sql $statement -Database $ATHENA_DB
  }
  Log-Ok "Created/updated $($statements.Count) Athena objects in $ATHENA_DB"

  # -------------------------------------------------------------------------
  # Step Functions state machine
  # -------------------------------------------------------------------------
  Log-Step "Step Functions"
  $asl = @{
    Comment = "Payment & settlement analytics pipeline"
    StartAt = "RefreshMerchantDimension"
    States = @{
      RefreshMerchantDimension = @{
        Type = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = @{
          JobName = $MERCHANT_JOB
          Arguments = @{ "--run_id.$" = "$.run_id" }
        }
        ResultPath = "$.merchantResult"
        Retry = @(
          @{ ErrorEquals = @("Glue.AWSGlueException", "States.TaskFailed"); IntervalSeconds = 30; MaxAttempts = 2; BackoffRate = 2.0 }
        )
        Catch = @(@{ ErrorEquals = @("States.ALL"); Next = "PipelineFailed" })
        Next = "BuildAnalytics"
      }
      BuildAnalytics = @{
        Type = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = @{
          JobName = $BUILD_JOB
          Arguments = @{ "--run_id.$" = "$.run_id" }
        }
        ResultPath = "$.buildResult"
        Retry = @(
          @{ ErrorEquals = @("Glue.AWSGlueException", "States.TaskFailed"); IntervalSeconds = 30; MaxAttempts = 2; BackoffRate = 2.0 }
        )
        Catch = @(@{ ErrorEquals = @("States.ALL"); Next = "PipelineFailed" })
        Next = "PipelineSucceeded"
      }
      PipelineSucceeded = @{ Type = "Succeed" }
      PipelineFailed = @{
        Type = "Fail"
        Error = "PipelineFailed"
        Cause = "A Glue job failed. Check the Step Functions execution history and CloudWatch logs."
      }
    }
  }
  $aslFile = Join-Path $tmp "pipeline.asl.json"
  $aslJson = $asl | ConvertTo-Json -Depth 20
  Write-LfFile -Path $aslFile -Text $aslJson

  $sfnArn = Invoke-Aws stepfunctions list-state-machines `
    --query "stateMachines[?name=='$SFN_NAME'].stateMachineArn" --output text
  if (Test-Empty $sfnArn) {
    $createSfn = @{
      name = $SFN_NAME
      definition = $aslJson
      roleArn = $sfnRoleArn
      type = "STANDARD"
    } | ConvertTo-Json -Depth 20
    $createSfnFile = Join-Path $tmp "sfn-create.json"
    Write-LfFile -Path $createSfnFile -Text $createSfn
    Invoke-Aws stepfunctions create-state-machine --cli-input-json "file://$createSfnFile" | Out-Null
    $sfnArn = Invoke-Aws stepfunctions list-state-machines `
      --query "stateMachines[?name=='$SFN_NAME'].stateMachineArn" --output text
    Log-Ok "Created state machine $SFN_NAME"
  } else {
    $updateSfn = @{
      stateMachineArn = $sfnArn
      definition = $aslJson
      roleArn = $sfnRoleArn
    } | ConvertTo-Json -Depth 20
    $updateSfnFile = Join-Path $tmp "sfn-update.json"
    Write-LfFile -Path $updateSfnFile -Text $updateSfn
    Invoke-Aws stepfunctions update-state-machine --cli-input-json "file://$updateSfnFile" | Out-Null
    Log-Ok "Updated state machine $SFN_NAME"
  }

  $eventsPolicy = @{
    Version = "2012-10-17"
    Statement = @(
      @{ Effect = "Allow"; Action = @("states:StartExecution"); Resource = @($sfnArn) }
    )
  } | ConvertTo-Json -Depth 10
  Put-RolePolicy -RoleName $EVENTS_ROLE -PolicyName "payment-analytics-start-sfn" -PolicyJson $eventsPolicy

  # -------------------------------------------------------------------------
  # EventBridge schedule
  # -------------------------------------------------------------------------
  Log-Step "Schedule"
  if ($NoSchedule) {
    Invoke-AwsSafe events disable-rule --name $RULE_NAME | Out-Null
    Log-Warn "Schedule disabled (-NoSchedule). Run .\platform\run.ps1 to trigger manually."
  } else {
    Invoke-Aws events put-rule --name $RULE_NAME --schedule-expression $Schedule --state ENABLED `
      --description "Runs the payment analytics pipeline" | Out-Null
    $target = @{
      Rule = $RULE_NAME
      Targets = @(
        @{
          Id = "pipeline"
          Arn = $sfnArn
          RoleArn = $eventsRoleArn
          InputTransformer = @{
            InputPathsMap = @{ time = '$.time' }
            InputTemplate = '{"run_id": "<time>"}'
          }
        }
      )
    }
    $targetFile = Join-Path $tmp "events-target.json"
    Write-LfFile -Path $targetFile -Text ($target | ConvertTo-Json -Depth 10)
    Invoke-Aws events put-targets --cli-input-json "file://$targetFile" | Out-Null
    Log-Ok "Scheduled $SFN_NAME with $Schedule"
  }

  # -------------------------------------------------------------------------
  # Summary
  # -------------------------------------------------------------------------
  Write-Host ""
  Write-Host "========================================" -ForegroundColor White
  Write-Host "DATA PLATFORM DEPLOYED" -ForegroundColor Green
  Write-Host "========================================" -ForegroundColor White
  Write-Host "Glue jobs       : $MERCHANT_JOB, $BUILD_JOB"
  Write-Host "State machine   : $SFN_NAME"
  Write-Host "Schedule        : $(if ($NoSchedule) { 'disabled' } else { $Schedule })"
  Write-Host "Athena database : $ATHENA_DB (workgroup $ATHENA_WG)"
  Write-Host "Platform bucket : s3://$Bucket"
  Write-Host "  silver/       : normalized payments, fees, settlements"
  Write-Host "  gold/         : facts + aggregates"
  Write-Host "  _dq/          : data-quality reports"
  Write-Host "  _control/     : run manifests"
  Write-Host ""
  Write-Host "Run now: .\platform\run.ps1 -Profile $Profile"
  Write-Host "Query  : Athena -> $ATHENA_WG -> $ATHENA_DB -> v_dashboard_daily"
  Write-Host ""

  if (-not $SkipRun) {
    Log-Step "Running the pipeline once"
    $runId = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
    $startInput = @{
      stateMachineArn = $sfnArn
      name = "deploy-$runId"
      input = (@{ run_id = $runId } | ConvertTo-Json -Compress)
    } | ConvertTo-Json -Depth 10
    $startFile = Join-Path $tmp "sfn-start.json"
    Write-LfFile -Path $startFile -Text $startInput
    $executionArn = Invoke-Aws stepfunctions start-execution --cli-input-json "file://$startFile" `
      --query 'executionArn' --output text
    Log-Info "Execution: $executionArn"
    $status = ""
    for ($i = 0; $i -lt 120; $i++) {
      $status = Invoke-Aws stepfunctions describe-execution --execution-arn $executionArn --query 'status' --output text
      if ($status -in @("SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED")) { break }
      Start-Sleep -Seconds 15
    }
    if ($status -eq "SUCCEEDED") {
      Log-Ok "Pipeline execution succeeded"
    } else {
      $errText = Invoke-Aws stepfunctions describe-execution --execution-arn $executionArn --query 'error' --output text
      $cause = Invoke-Aws stepfunctions describe-execution --execution-arn $executionArn --query 'cause' --output text
      Die "Pipeline execution ended with $status. $errText $cause"
    }
  }
}
finally {
  Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
}

param([switch]$RequireDistinctWorkers)

$ErrorActionPreference = 'Stop'
$api = 'http://127.0.0.1:8080'
$zipkin = 'http://127.0.0.1:9411'
$grafana = 'http://127.0.0.1:3000'

function Assert($Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

$ds = Invoke-RestMethod "$grafana/api/datasources/name/Workflow%20logs"
$field = $ds.jsonData.derivedFields | Where-Object { $_.name -eq 'traceId' }
Assert ($field.url -eq "$zipkin/zipkin/traces/" + '${__value.raw}') 'Zipkin link is not provisioned'

$run = Invoke-RestMethod "$api/workflows" -Method Post -ContentType 'application/json' -InFile (
    Join-Path $PSScriptRoot '../examples/parallel.json')
$id = $run.id
$tag = [uri]::EscapeDataString("workflow.run.id=$id")
$logQuery = [uri]::EscapeDataString(('{service_name=~"workflow-.+"} |= "workflowId=' + $id + '"'))
$deadline = (Get-Date).AddSeconds(45)
$allSpans = @()
$lines = @()
$expectedAttempts = 0
do {
    Start-Sleep -Milliseconds 1000
    $status = Invoke-RestMethod "$api/workflows/$id"
    Assert ($status.status -ne 'FAILED') "Workflow $id failed"
    if ($status.status -eq 'COMPLETED') {
        $expectedAttempts = ($status.steps.PSObject.Properties | ForEach-Object {
            $_.Value.attempts.Count
        } | Measure-Object -Sum).Sum
    }
    $traces = Invoke-RestMethod "$zipkin/api/v2/traces?annotationQuery=$tag&limit=20"
    $allSpans = @($traces | ForEach-Object { $_ } | Where-Object { $_.id })
    $logs = Invoke-RestMethod "$grafana/api/datasources/proxy/uid/$($ds.uid)/loki/api/v1/query_range?query=$logQuery"
    $lines = @($logs.data.result | ForEach-Object { $_.values | ForEach-Object { $_[1] } })
} until (($status.status -eq 'COMPLETED' -and $allSpans.Count -ge (1 + $expectedAttempts) -and
        $lines.Count -ge (1 + $expectedAttempts)) -or
        (Get-Date) -gt $deadline)

Assert ($status.status -eq 'COMPLETED') "Workflow $id did not complete"
$roots = @($allSpans | Where-Object { $_.name -eq 'workflow.start' })
$attempts = @($allSpans | Where-Object { $_.name -eq 'workflow.step.execute' })
Assert ($roots.Count -eq 1 -and $attempts.Count -eq $expectedAttempts -and
    $allSpans.Count -eq (1 + $expectedAttempts)) 'Unexpected span count'
$root = $roots[0]
Assert (-not $root.parentId) 'Workflow start should be the trace root'
foreach ($span in $allSpans) {
    Assert ($span.traceId -eq $root.traceId -and $span.tags.'workflow.run.id' -eq $id) 'Uncorrelated span'
}
foreach ($step in $status.steps.PSObject.Properties) {
    foreach ($attempt in $step.Value.attempts) {
        $span = @($attempts | Where-Object {
            $_.tags.'workflow.step.id' -eq $step.Name -and $_.tags.'workflow.step.attempt' -eq [string]$attempt.number
        })
        Assert ($span.Count -eq 1 -and $span[0].parentId -eq $root.id) "Bad span for $($step.Name) attempt $($attempt.number)"
        $span = $span[0]
        $expected = "traceId=$($span.traceId) spanId=$($span.id) workflowId=$id stepId=$($step.Name) attempt=$($attempt.number)"
        Assert (@($lines | Where-Object { $_.StartsWith("$expected ") }).Count -eq 1) "Missing log for $($step.Name) attempt $($attempt.number)"
    }
}
$process = $attempts | Where-Object { $_.tags.'workflow.step.id' -eq 'process' }
$validate = $attempts | Where-Object { $_.tags.'workflow.step.id' -eq 'validate' }
if ($RequireDistinctWorkers) {
    Assert ($process.localEndpoint.serviceName -ne $validate.localEndpoint.serviceName) 'Expected two workers'
}
Assert (($process.timestamp -lt ($validate.timestamp + $validate.duration)) -and
        ($validate.timestamp -lt ($process.timestamp + $process.duration))) 'Parallel spans did not overlap'
$link = $field.url.Replace('${__value.raw}', [string]$root.traceId)
Assert ((Invoke-WebRequest -UseBasicParsing $link).StatusCode -eq 200) 'Zipkin trace page was unreachable'
Write-Host "Workflow $id, trace $($root.traceId), $($attempts.Count) child spans and $($lines.Count) correlated log entries."

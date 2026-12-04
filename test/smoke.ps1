param([string]$BaseUrl = 'http://localhost:8080', [switch]$RequireDistinctWorkers)
$ErrorActionPreference = 'Stop'

function Assert($Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Submit([string]$Example) {
    $body = Get-Content -LiteralPath (Join-Path $PSScriptRoot "../examples/$Example.json") -Raw
    Invoke-RestMethod "$BaseUrl/workflows" -Method Post -ContentType 'application/json' -Body $body
}

function Wait-Run([string]$Id, [string]$Expected) {
    $deadline = (Get-Date).AddSeconds(45)
    do {
        $run = Invoke-RestMethod "$BaseUrl/workflows/$Id"
        if ($run.status -in @('COMPLETED', 'FAILED')) {
            Assert ($run.status -eq $Expected) "Unexpected run status $($run.status)"
            return $run
        }
        Start-Sleep -Milliseconds 250
    } while ((Get-Date) -lt $deadline)
    throw "Run $Id timed out"
}

$run = Wait-Run (Submit 'sequential').id 'COMPLETED'
Assert ($run.steps.fetch.attempts.Count -eq 1) 'Duplicate fetch'
Assert ([datetimeoffset]$run.steps.publish.attempts[0].startedAt -ge
    [datetimeoffset]$run.steps.fetch.attempts[0].endedAt) 'Dependency order violated'

$run = Wait-Run (Submit 'parallel').id 'COMPLETED'
$process = $run.steps.process.attempts[0]
$validate = $run.steps.validate.attempts[0]
if ($RequireDistinctWorkers) {
    Assert ($process.workerId -ne $validate.workerId) 'Branches ran on the same worker'
}
Assert (([datetimeoffset]$process.startedAt -lt [datetimeoffset]$validate.endedAt) -and
    ([datetimeoffset]$validate.startedAt -lt [datetimeoffset]$process.endedAt)) 'Branches did not overlap'
foreach ($step in $run.definition.steps) {
    $started = [datetimeoffset]$run.steps.PSObject.Properties[$step.id].Value.attempts[0].startedAt
    foreach ($dependency in $step.dependsOn) {
        $attempts = $run.steps.PSObject.Properties[$dependency].Value.attempts
        Assert ($started -ge [datetimeoffset]$attempts[-1].endedAt) "$($step.id) started before $dependency finished"
    }
}
$enrich = $run.steps.enrich.attempts
Assert ($enrich.Count -eq 2 -and $enrich[0].status -eq 'FAILED' -and
    $enrich[1].status -eq 'COMPLETED') 'Enrichment did not recover on retry'
Assert ([datetimeoffset]$enrich[1].startedAt -ge ([datetimeoffset]$enrich[0].endedAt).AddMilliseconds(1500)) 'Enrichment retried before backoff elapsed'

$run = Wait-Run (Submit 'retry').id 'FAILED'
Assert ($run.steps.transient.attempts.Count -eq 3) 'Incorrect transient retry count'
Assert ($run.steps.permanent.attempts.Count -eq 2) 'Incorrect permanent retry count'
Assert ($run.steps.blocked.attempts.Count -eq 0) 'Blocked step ran'
$history = Invoke-RestMethod "$BaseUrl/workflows/$($run.id)/steps/permanent"
Assert ($history.status -eq 'FAILED' -and $history.attempts[0].error) 'Step history is incomplete'
$new = Invoke-RestMethod "$BaseUrl/workflows/$($run.id)/retry" -Method Post
$retried = Wait-Run $new.id 'FAILED'
Assert ($retried.id -ne $run.id -and $retried.retryOf -eq $run.id) 'Retry lineage missing'
Write-Host 'Workflow smoke tests passed.'

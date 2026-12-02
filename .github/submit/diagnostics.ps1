param (
    [Parameter(Mandatory = $true)]
    [ValidateNotNullOrEmpty()]
    [string]
    $uniqueRunId
)

# Prints what Databricks knows about a failed test run, so that the cause can be
# found from the CI log after the workspace has been deleted.
# Every command is allowed to fail, so that as much as possible is collected.

. "$PSScriptRoot/connect.ps1" -uniqueRunId $uniqueRunId

if (-not (Test-Path test.json)) {
    Write-Host "No test run was submitted, so there is nothing to collect."
    return
}

$runId = (Get-Content test.json | ConvertFrom-Json).run_id
Write-Host "=== Run $runId" -ForegroundColor Green
$run = databricks jobs get-run $runId -o json | ConvertFrom-Json
Write-Host "Run state: $($run.state | ConvertTo-Json -Compress)"

foreach ($task in $run.tasks) {
    Write-Host "=== Task $($task.task_key)" -ForegroundColor Green
    Write-Host "Task state: $($task.state | ConvertTo-Json -Compress)"
    $output = databricks jobs get-run-output $task.run_id -o json | ConvertFrom-Json
    Write-Host "Error: $($output.error)"
    Write-Host "Error trace:"
    Write-Host $output.error_trace
    Write-Host "Logs:"
    Write-Host $output.logs

    $clusterId = $task.cluster_instance.cluster_id
    if (-not $clusterId) {
        Write-Host "The task has no cluster."
        continue
    }

    Write-Host "=== Cluster events for $clusterId" -ForegroundColor Green
    databricks clusters events $clusterId -o json

    $logDir = "dbfs:/Volumes/$resourceName/volumes/tests/cluster-logs/$clusterId/driver"
    Write-Host "=== Driver logs in $logDir" -ForegroundColor Green
    databricks fs ls $logDir
    foreach ($file in "stdout", "stderr", "log4j-active.log") {
        Write-Host "=== Last 300 lines of $file" -ForegroundColor Green
        databricks fs cat "$logDir/$file" | Select-Object -Last 300
    }
}

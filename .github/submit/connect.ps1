param (
    [Parameter(Mandatory = $true)]
    [ValidateNotNullOrEmpty()]
    [string]
    $uniqueRunId
)

###############################################################################################
# Get the resource group name and resource name
###############################################################################################
$resourceName = "spetlr$uniqueRunId"  # This name is also used in the Terraform section
$resourceGroupName  = $resourceName  # This name is also used in the Terraform section

Write-Host "Resource group name is $resourceGroupName"
Write-Host "Resource name is $resourceName"

###############################################################################################
# Connect to Databricks
###############################################################################################
Write-Host "Get Databricks workspace URL" -ForegroundColor Green
$workspaceUrl = az resource show `
    --resource-group $resourceGroupName `
    --name $resourceName `
    --resource-type "Microsoft.Databricks/workspaces" `
    --query properties.workspaceUrl `
    --out tsv

$workspaceUrl = "https://$workspaceUrl"
Write-Host "Workspace URL is: $workspaceUrl" -ForegroundColor DarkYellow

# Write-Host "Get Databricks captain SPN id " -ForegroundColor Green
$workspaceSpnId = az keyvault secret show `
     --vault-name $resourceName `
     --name "Captain--ClientId" `
     --query value `
     --out tsv

# Write-Host "Get Databricks captain SPN secret " -ForegroundColor Green
$workspaceSpnToken = az keyvault secret show `
    --vault-name $resourceName `
    --name "Captain--DbSecret" `
    --query value `
    --out tsv

$env:DATABRICKS_HOST = $workspaceUrl
$env:DATABRICKS_CLIENT_ID = $workspaceSpnId
$env:DATABRICKS_CLIENT_SECRET = $workspaceSpnToken

###############################################################################################
# Wait for OAuth login to work
###############################################################################################
# A new workspace can reject OAuth logins with "Workspace ... is inaccessible"
# for a few minutes after Azure reports it as ready.
Write-Host "Wait for the workspace to accept OAuth logins" -ForegroundColor Green
$basicAuth = [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes("${workspaceSpnId}:${workspaceSpnToken}")
)
$deadline = (Get-Date).AddMinutes(10)
# Logins can fail again after the first success, so require several in a row.
$requiredSuccesses = 5
$successes = 0
while ($successes -lt $requiredSuccesses) {
    try {
        Invoke-RestMethod `
            -Method Post `
            -Uri "$workspaceUrl/oidc/v1/token" `
            -Headers @{ Authorization = "Basic $basicAuth" } `
            -Body @{ grant_type = "client_credentials"; scope = "all-apis" } | Out-Null
        $successes++
        Write-Host "OAuth login works ($successes of $requiredSuccesses in a row)"
    }
    catch {
        if ((Get-Date) -gt $deadline) {
            throw "The workspace did not accept OAuth logins within 10 minutes: $($_.Exception.Message)"
        }
        $successes = 0
        Write-Host "OAuth login not ready yet: $($_.Exception.Message)"
    }
    if ($successes -lt $requiredSuccesses) {
        Start-Sleep -Seconds 15
    }
}

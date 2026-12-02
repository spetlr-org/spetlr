
$repoRoot = (git rev-parse --show-toplevel)

Push-Location -Path $repoRoot

# we want a really clean build (even locally)
if (Test-Path -Path dist) {
    Remove-Item -Force -Recurse dist
}

uv build --wheel

Pop-Location

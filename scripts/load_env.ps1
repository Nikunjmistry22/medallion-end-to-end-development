# Loads KEY=VALUE lines from .env into the current PowerShell session (for dbt / snow).
# Usage (note the leading dot):   . .\scripts\load_env.ps1
$envFile = Join-Path $PSScriptRoot "..\.env"
if (-not (Test-Path $envFile)) { Write-Error ".env not found - copy .env.example to .env"; return }
Get-Content $envFile | ForEach-Object {
    $line = $_.Trim()
    if ($line -and -not $line.StartsWith("#") -and $line.Contains("=")) {
        $k, $v = $line.Split("=", 2)
        if ($v.Trim()) { Set-Item -Path "Env:$($k.Trim())" -Value $v.Trim().Trim('"') }
    }
}
Write-Host "Loaded .env into this session"

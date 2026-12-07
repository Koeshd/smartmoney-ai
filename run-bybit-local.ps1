param(
    [Parameter(Mandatory=$true)][string]$Python
)

$ErrorActionPreference = 'Stop'
$env:SMC_LOCAL_EXECUTOR_DIR = Join-Path $env:LOCALAPPDATA 'SmartMoneyAI\BybitLive'
$credentialFile = Join-Path $env:SMC_LOCAL_EXECUTOR_DIR 'credentials.dpapi'
Add-Type -AssemblyName System.Security.Cryptography.ProtectedData
$encrypted = [IO.File]::ReadAllBytes($credentialFile)
$plain = [Security.Cryptography.ProtectedData]::Unprotect(
    $encrypted, $null, [Security.Cryptography.DataProtectionScope]::CurrentUser)
try {
    $values = [Text.Encoding]::UTF8.GetString($plain) | ConvertFrom-Json
    $env:BYBIT_LIVE_KEY = $values.apiKey
    $env:BYBIT_LIVE_SECRET = $values.secret
    $env:SMC_LOCAL_DASH_PASSWORD = $values.dashboard
} finally {
    [Array]::Clear($plain, 0, $plain.Length)
}

$entry = 'import runpy, sys; from pathlib import Path; script = Path(sys.argv[1]); sys.path.insert(0, str(script.parent)); runpy.run_path(str(script), run_name="__main__")'
& $Python -c $entry (Join-Path $PSScriptRoot 'bybit_worker.py')
exit $LASTEXITCODE

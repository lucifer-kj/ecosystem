$ErrorActionPreference = "SilentlyContinue"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$env:Path = "C:\Users\USER\bin;" + $env:Path

function Test-TcpPort($HostName, $Port, $TimeoutMs = 800) {
    try {
        $client = New-Object System.Net.Sockets.TcpClient
        $iar = $client.BeginConnect($HostName, $Port, $null, $null)
        $ok = $iar.AsyncWaitHandle.WaitOne($TimeoutMs, $false)
        if ($ok -and $client.Connected) {
            $client.EndConnect($iar)
            $client.Close()
            return $true
        }
        $client.Close()
    } catch {}
    return $false
}

$tunnelProc = $null

if (Test-TcpPort "127.0.0.1" 8090 400) {
    $env:GATEWAY_URL = "http://127.0.0.1:8090"
    $env:INGRESS_URL = "http://127.0.0.1:8091"
	$env:VAULT_URL   = "http://127.0.0.1:8092"
	$env:SPAWNER_URL = "http://127.0.0.1:8093"
	$env:DEV_URL     = "http://127.0.0.1:8094"
} elseif (Test-TcpPort "100.74.76.71" 8090 800) {
	$env:GATEWAY_URL = "http://100.74.76.71:8090"
	$env:INGRESS_URL = "http://100.74.76.71:8091"
	$env:VAULT_URL   = "http://100.74.76.71:8092"
	$env:SPAWNER_URL = "http://100.74.76.71:8093"
	$env:DEV_URL     = "http://100.74.76.71:8094"
} else {
    Write-Host "Tailscale offline; opening SSH tunnel to friday-server..." -ForegroundColor DarkGray
    $tunnelProc = Start-Process -FilePath "ssh" -ArgumentList @(
        "-i", "C:\Users\USER\Documents\id_ed25519_clean",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "ServerAliveInterval=30",
        "-N",
        "-L", "8090:127.0.0.1:8090",
        "-L", "8091:127.0.0.1:8091",
        "-L", "8092:127.0.0.1:8092",
        "-L", "8093:127.0.0.1:8093",
        "-L", "8094:127.0.0.1:8094",
        "-L", "8222:127.0.0.1:8222",
        "root@201.79.32.159"
    ) -WindowStyle Hidden -PassThru

    $ready = $false
    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Milliseconds 200
        if (Test-TcpPort "127.0.0.1" 8090 300) { $ready = $true; break }
        if ($tunnelProc.HasExited) { break }
    }

    if ($ready) {
        $env:GATEWAY_URL = "http://127.0.0.1:8090"
        $env:INGRESS_URL = "http://127.0.0.1:8091"
        $env:VAULT_URL   = "http://127.0.0.1:8092"
        $env:SPAWNER_URL = "http://127.0.0.1:8093"
        $env:DEV_URL     = "http://127.0.0.1:8094"
        Register-EngineEvent PowerShell.Exiting -Action {
            if ($tunnelProc -and -not $tunnelProc.HasExited) {
                Stop-Process -Id $tunnelProc.Id -Force -ErrorAction SilentlyContinue
            }
        } | Out-Null
    } else {
        Write-Host "Failed to open SSH tunnel. Check network/SSH key." -ForegroundColor Red
    }
}

function global:prompt {
    $dir = Split-Path -Leaf (Get-Location)
    Write-Host "◆ " -NoNewline -ForegroundColor DarkYellow
    Write-Host "$dir " -NoNewline -ForegroundColor Cyan
    Write-Host "❯ " -NoNewline -ForegroundColor DarkGray
    return " "
}

& "c:\Users\USER\Documents\Builds\ecosystem\bin\ops.exe"

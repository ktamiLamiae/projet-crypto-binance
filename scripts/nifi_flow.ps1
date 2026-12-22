param(
    [ValidateSet("start", "stop")]
    [string]$Action = "start",
    [string]$NiFiUrl = "https://localhost:8443",
    [string]$Username = "admin",
    [string]$Password = "adminadminadmin"
)

$ErrorActionPreference = "Stop"
$tmp = Join-Path $env:TEMP ("nifi_flow_" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $tmp | Out-Null

function Get-NiFiJson([string]$Path, [string]$Token) {
    $out = Join-Path $tmp ("resp_" + [guid]::NewGuid().ToString("N") + ".json")
    $code = curl.exe -sk -H "Authorization: Bearer $Token" "${NiFiUrl}${Path}" -o $out -w "%{http_code}"
    if ([int]$code -ne 200) { throw "NiFi GET $Path -> HTTP $code" }
    return Get-Content $out -Raw | ConvertFrom-Json
}

try {
    $tokenFile = Join-Path $tmp "token.txt"
    $code = curl.exe -sk -X POST "${NiFiUrl}/nifi-api/access/token" `
        -d "username=$Username&password=$Password" -o $tokenFile -w "%{http_code}"
    if ([int]$code -ne 201) { throw "Authentification NiFi impossible (HTTP $code)" }
    $token = (Get-Content $tokenFile -Raw).Trim()

    $groups = Get-NiFiJson "/nifi-api/process-groups/root/process-groups" $token
    $pg = $groups.processGroups | Where-Object { $_.component.name -eq "Binance_Ingestion" } | Select-Object -First 1
    if (-not $pg) { throw "Process group 'Binance_Ingestion' introuvable dans NiFi." }
    $pgId = $pg.id
    Write-Host "NiFi process group : $pgId"

    $flow = Get-NiFiJson "/nifi-api/flow/process-groups/$pgId" $token
    $processors = @($flow.processGroupFlow.flow.processors)
    $targets = $processors | Where-Object { $_.component.name -in @("ConnectWebSocket", "PublishKafka_2_6") }
    if ($targets.Count -lt 2) { throw "Processeurs NiFi introuvables dans le groupe." }

    if ($Action -eq "start") {
        # Le client WebSocket doit être démarré avant le publish Kafka.
        $ordered = @($targets | Where-Object { $_.component.name -eq "ConnectWebSocket" }) + @($targets | Where-Object { $_.component.name -eq "PublishKafka_2_6" })
    } else {
        # Arrêt inverse : on arrête d'abord Kafka, puis le WebSocket.
        $ordered = @($targets | Where-Object { $_.component.name -eq "PublishKafka_2_6" }) + @($targets | Where-Object { $_.component.name -eq "ConnectWebSocket" })
    }

    foreach ($item in $ordered) {
        $id = $item.id
        $entity = Get-NiFiJson "/nifi-api/processors/$id" $token
        $state = if ($Action -eq "start") { "RUNNING" } else { "STOPPED" }
        $body = @{ revision = @{ version = $entity.revision.version }; state = $state } | ConvertTo-Json
        $bodyFile = Join-Path $tmp "runstatus_$id.json"
        [IO.File]::WriteAllText($bodyFile, $body, [Text.UTF8Encoding]::new($false))
        $code = curl.exe -sk -X PUT -H "Authorization: Bearer $token" -H "Content-Type: application/json" `
            --data-binary "@$bodyFile" "${NiFiUrl}/nifi-api/processors/$id/run-status" -o "$tmp/run_$id.json" -w "%{http_code}"
        if ([int]$code -ne 200) { throw "Run-status NiFi $id -> HTTP $code" }
        $resp = Get-Content "$tmp/run_$id.json" -Raw | ConvertFrom-Json
        Write-Host ("{0} : {1}" -f $entity.component.name, $resp.component.state)
    }
}
finally {
    Remove-Item $tmp -Recurse -Force -ErrorAction SilentlyContinue
}

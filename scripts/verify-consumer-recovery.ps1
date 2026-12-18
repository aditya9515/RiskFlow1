#Requires -Version 7.4
[CmdletBinding()]
param(
    [ValidateRange(1,10)][int]$Runs = 3,
    [ValidateRange(5,300)][int]$TimeoutSeconds = 60,
    [switch]$SelfTest
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot
$project = 'rfcheck-' + [guid]::NewGuid().ToString('N')
$consumer = 'risk-decision-consumer'
$services = 'postgres','migrate','kafka','kafka-init','redis','payment-api','outbox-publisher','risk-service',$consumer
$source = Join-Path $root 'compose.yaml'
$variables = [regex]::Matches((Get-Content $source -Raw),'\${([A-Z0-9_]+)') | ForEach-Object { $_.Groups[1].Value }

# Bound even a hung Docker CLI. Do not inherit Compose or database settings.
function Invoke-Engine([string[]]$Arguments, [int]$Limit = 30) {
    $info = [Diagnostics.ProcessStartInfo]::new('docker')
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = $info.RedirectStandardError = $true
    foreach ($key in @($info.Environment.Keys)) {
        if ($key -match '^(COMPOSE_|DOCKER_HOST$|DOCKER_CONTEXT$)' -or $key -in $variables) {
            [void]$info.Environment.Remove($key)
        }
    }
    foreach ($arg in $Arguments) { $info.ArgumentList.Add($arg) }
    $proc = [Diagnostics.Process]::Start($info)
    try {
        $out = $proc.StandardOutput.ReadToEndAsync()
        $err = $proc.StandardError.ReadToEndAsync()
        if (!$proc.WaitForExit(1000 * $Limit)) {
            $proc.Kill($true)
            throw "Docker timed out after $Limit seconds"
        }
        if ($proc.ExitCode) {
            $detail = ($err.Result -split '\r?\n' | Where-Object { $_ } | Select-Object -Last 3) -join ' '
            throw ("Docker failed: " + ($detail -replace '[a-f0-9]{32,}', '[redacted]'))
        }
        $out.Result.Trim()
    } finally { $proc.Dispose() }
}

function Assert-Owner([string]$Owner, [string]$Service) {
    if ($project -cnotmatch '^rfcheck-[0-9a-f]{32}$' -or $Owner -cne $project -or $Service -cne $consumer) {
        throw 'Refusing to change an unrelated container'
    }
}

function Wait-Until([scriptblock]$Probe, [string]$Step, [double]$Seconds = $TimeoutSeconds) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    do {
        $value = & $Probe
        if ($value) { return $value }
        Start-Sleep -Milliseconds 300
    } while ($timer.Elapsed.TotalSeconds -lt $Seconds)
    throw "Timed out waiting for $Step"
}

function Assert-State($Row, [bool]$Pending) {
    $valid = if ($Pending) { $Row.status -eq 'PENDING_RISK' } else { $Row.status -in 'ALLOWED','REVIEW','BLOCKED' }
    $count = [int](!$Pending)
    if (!$valid -or $Row.published -ne 1 -or $Row.decisions -ne $count -or $Row.audits -ne $count) {
        throw "Unexpected payment state: $($Row | ConvertTo-Json -Compress)"
    }
}

if ($SelfTest) {
    Assert-Owner $project $consumer
    $row = @{status='PENDING_RISK';published=1;decisions=0;audits=0}
    Assert-State $row $true
    foreach ($status in 'ALLOWED','REVIEW','BLOCKED') {
        Assert-State @{status=$status;published=1;decisions=1;audits=1} $false
    }

    # Change one field at a time so another guard cannot mask a regression.
    foreach ($bad in @(
        @{field='published';value=0}
        @{field='published';value=2}
        @{field='decisions';value=0}
        @{field='decisions';value=2}
        @{field='audits';value=0}
        @{field='audits';value=2}
        @{field='status';value='PENDING_RISK'}
    )) {
        $terminal = @{status='ALLOWED';published=1;decisions=1;audits=1}
        $terminal[$bad.field] = $bad.value
        try { Assert-State $terminal $false }
        catch {
            if ($_.Exception.Message -like 'Unexpected payment state:*') { continue }
            throw
        }
        throw "Accepted invalid terminal state with $($bad.field)=$($bad.value)"
    }

    foreach ($case in @(
        @{action={Assert-Owner 'riskflow1' $consumer}; expected='Refusing*'}
        @{action={Assert-Owner $project 'postgres'}; expected='Refusing*'}
        @{action={Wait-Until { $false } 'fixture' 0.01}; expected='Timed out*'}
        @{action={Assert-State $row $false}; expected='Unexpected*'}
    )) {
        try { & $case.action; throw 'Negative check failed' }
        catch { if ($_.Exception.Message -notlike $case.expected) { throw } }
    }
    'Self-test passed: ownership, service, timeout, payment states and row counts'
    return
}

function Invoke-Stack([string[]]$Command, [int]$Limit = 30) {
    Invoke-Engine ($compose + $Command) $Limit
}

function Set-Consumer([ValidateSet('stop','start')]$Action) {
    $labels = Invoke-Engine @('inspect','--format','{{json .Config.Labels}}',$consumerID) | ConvertFrom-Json
    Assert-Owner $labels.'com.docker.compose.project' $labels.'com.docker.compose.service'
    $null = Invoke-Engine @($Action,$consumerID)
    $running = Invoke-Engine @('inspect','--format','{{.State.Running}}',$consumerID)
    if ($running -ne ($Action -eq 'start').ToString()) { throw "Consumer did not $Action" }
}

function Get-PaymentState([guid]$Payment) {
    $sql = @"
SELECT json_build_object('status', p.status,
 'published', (SELECT count(*) FROM outbox_events WHERE aggregate_id=p.id AND published_at IS NOT NULL),
 'decisions', (SELECT count(*) FROM payment_decisions WHERE payment_id=p.id),
 'audits', (SELECT count(*) FROM audit_events WHERE aggregate_id=p.id AND event_type='RISK_DECISION_RECORDED'))
FROM payments p WHERE p.id='$Payment';
"@
    Invoke-Stack @('exec','-T','postgres','psql','-XAt','-v','ON_ERROR_STOP=1','-U','rfcheck','-d','rfcheck','-c',$sql) 10 | ConvertFrom-Json
}

function Submit-Payment([string]$Key, [int]$Expected) {
    $payload = @{customer_id=$Key;merchant_id='demo';device_id=$Key;amount_minor=1250;currency='USD';country='IN'}
    $response = Invoke-WebRequest "$base/v1/payments" -Method Post -Headers @{'Idempotency-Key'=$Key} `
        -Body ($payload | ConvertTo-Json -Compress) -ContentType application/json -TimeoutSec 8 -NoProxy -MaximumRedirection 0
    if ($response.StatusCode -ne $Expected) { throw "Expected HTTP $Expected, got $($response.StatusCode)" }
    [guid]($response.Content | ConvertFrom-Json).id
}

function Wait-Decision([guid]$Payment) {
    Wait-Until {
        $row = Get-PaymentState $Payment
        if ($row.status -ne 'PENDING_RISK') { Assert-State $row $false; $row }
    } 'decision persistence'
}

function Test-Recovery {
    $key = [guid]::NewGuid().ToString('N')
    Set-Consumer stop
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $payment = Submit-Payment $key 201
    $accepted = $timer.ElapsedMilliseconds
    $pending = Wait-Until {
        $row = Get-PaymentState $payment
        if ($row.published) { Assert-State $row $true; $row }
    } 'outbox publication'
    $timer.Restart()
    Set-Consumer start
    $final = Wait-Decision $payment
    $elapsed = $timer.ElapsedMilliseconds
    if ((Submit-Payment $key 200) -ne $payment) { throw 'Replay returned a different payment' }
    $again = Get-PaymentState $payment
    Assert-State $again $false
    if ($again.status -ne $final.status) { throw 'Replay changed the decision' }
    [ordered]@{payment_id=$payment; acceptance_ms=$accepted; stopped=$pending; recovery_ms=$elapsed; recovered=$final; replay_http=200; replay=$again}
}

# An explicit local endpoint prevents accidentally targeting a remote Docker context.
$endpoint = Invoke-Engine @('context','inspect','--format','{{.Endpoints.docker.Host}}')
if ($endpoint -notmatch '^(npipe:////\./pipe/(dockerDesktopLinuxEngine|docker_engine)|unix:///[^ ]+)$') {
    throw 'A local Docker engine is required'
}
if ((Invoke-Engine @('info','--format','{{.OSType}}')) -ne 'linux') { throw 'Linux containers required' }
$work = [IO.Directory]::CreateTempSubdirectory('rfcheck-').FullName
$file = Join-Path $work 'stack.json'
$envFile = Join-Path $work 'demo.env'
$compose = @('compose','--project-directory',$root,'--env-file',$envFile,'-p',$project,'-f',$file)
$started = $false
try {
    $token = [guid]::NewGuid().ToString('N')
    @"
POSTGRES_USER=rfcheck
POSTGRES_DB=rfcheck
POSTGRES_PASSWORD=$([guid]::NewGuid().ToString('N'))
REVIEW_AUTH_CREDENTIALS_JSON='[{"reviewer_id":"demo","role":"risk_reviewer","token":"$token"}]'
"@ | Set-Content $envFile
    $model = Invoke-Engine @('compose','--env-file',$envFile,'-f',$source,'config','--format','json','--no-normalize','--no-path-resolution') | ConvertFrom-Json -AsHashtable
    $demo = @{services=@{};volumes=@{postgres_data=@{};redis_data=@{}}}
    foreach ($name in $services) {
        $svc = $model.services[$name]
        $svc.Remove('container_name')
        $svc.Remove('ports')
        $svc.restart = 'no'
        $demo.services[$name] = $svc
    }
    $demo.services['payment-api'].ports = @('127.0.0.1::8080')
    $demo | ConvertTo-Json -Depth 30 | Set-Content $file
    $config = Invoke-Stack @('config','--format','json') | ConvertFrom-Json -AsHashtable
    if ($config.name -ne $project -or $config.networks.default.name -ne "${project}_default") { throw 'Unsafe network' }
    foreach ($name in $config.volumes.Keys) {
        if ($config.volumes[$name].name -ne "${project}_$name") { throw 'Unsafe volume' }
    }
    foreach ($name in $services) {
        $svc = $config.services[$name]
        if ($svc.Contains('container_name') -or $svc.Contains('network_mode') -or $svc.Contains('profiles')) { throw "Unsafe service $name" }
        if ($svc.Contains('ports') -and ($name -ne 'payment-api' -or $svc.ports.Count -ne 1 -or $svc.ports[0].host_ip -ne '127.0.0.1')) { throw 'Unexpected port binding' }
        if ($svc.Contains('volumes')) {
            foreach ($mount in $svc.volumes) {
                if ($mount.type -eq 'volume' -and $demo.volumes.Contains($mount.source)) { continue }
                if ($name -eq 'migrate' -and $mount.type -eq 'bind' -and $mount.read_only -and $mount.target -eq '/migrations') { continue }
                throw "Unsafe mount for $name"
            }
        }
    }
    $filter = "label=com.docker.compose.project=$project"
    if ((Invoke-Engine @('ps','-aq','--filter',$filter)) -or (Invoke-Engine @('volume','ls','-q','--filter',$filter)) -or (Invoke-Engine @('network','ls','-q','--filter',$filter))) {
        throw 'Project already exists'
    }
    Write-Verbose "Starting disposable stack $project"
    $started = $true
    $null = Invoke-Stack @('up','-d','--build','--wait','--wait-timeout','180') 900
    $consumerID = Invoke-Stack @('ps','-q',$consumer)
    if ($consumerID -notmatch '^[a-f0-9]{64}$') { throw 'Expected one consumer' }
    $binding = Invoke-Stack @('port','payment-api','8080')
    if ($binding -notmatch '^127\.0\.0\.1:\d+$') { throw 'Unexpected API endpoint' }
    $base = "http://$binding"
    $baseline = Submit-Payment ([guid]::NewGuid().ToString('N')) 201
    $null = Wait-Decision $baseline
    $results = @(foreach ($i in 1..$Runs) {
        Write-Verbose "Recovery trial $i"
        Test-Recovery
    })
} finally {
    if ($started) {
        $null = Invoke-Stack @('down','--volumes','--rmi','local','--timeout','15') 150
        if ((Invoke-Engine @('ps','-aq','--filter',$filter)) -or (Invoke-Engine @('volume','ls','-q','--filter',$filter)) -or (Invoke-Engine @('network','ls','-q','--filter',$filter))) {
            throw "Incomplete cleanup for $project"
        }
    }
    foreach ($item in $file,$envFile) { [IO.File]::Delete($item) }
    [IO.Directory]::Delete($work)
}
[ordered]@{project=$project;baseline=$baseline;trials=$results;cleanup='verified'} | ConvertTo-Json -Depth 8

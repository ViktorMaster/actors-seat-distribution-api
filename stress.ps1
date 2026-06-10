# stress.ps1 - Load test: an active campaign with tens of thousands of applications.
#
# Preconditions are met by this script before the timed phase begins:
#   - all offers registered
#   - all applicants registered AND activated
#   - an applicant JWT minted locally for each (server only verifies signature/role/exp)
# Then the timed phase fires the priority POSTs (the "applications") with applicants in
# parallel and each applicant's priorities in order, and reports throughput. Each
# application triggers the seat-distribution cascade, stressing the actor system.
#
# Usage:
#   .\stress.ps1                          # defaults: 20000 applicants, 50 offers
#   .\stress.ps1 -Applicants 50000 -Offers 200 -Concurrency 128
#   .\stress.ps1 -PrioritiesPer 3         # each applicant applies to 3 offers

param(
    [int]    $Applicants    = 20000,
    [int]    $Offers        = 50,
    [int]    $PrioritiesPer = 2,      # applications submitted per applicant
    [int]    $Concurrency   = 64,     # parallel HTTP workers
    [string] $Base          = "http://localhost:8080",
    [string] $Password      = "Pass1234!"
)

$ErrorActionPreference = "Stop"
$swTotal = [System.Diagnostics.Stopwatch]::StartNew()

# -- Admin JWT (minted inline, same as the seed scripts) -----------------------
$secret = "change-me-in-production"
$now    = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$exp    = $now + 86400

function ConvertTo-B64Url([byte[]] $bytes) {
    [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
}

$header  = ConvertTo-B64Url ([Text.Encoding]::UTF8.GetBytes('{"alg":"HS256","typ":"JWT"}'))
$payload = ConvertTo-B64Url ([Text.Encoding]::UTF8.GetBytes(
    "{""sub"":""00000000-0000-0000-0000-000000000001"",""role"":""ADMIN"",""iat"":$now,""exp"":$exp}"))
$hmac     = New-Object System.Security.Cryptography.HMACSHA256
$hmac.Key = [Text.Encoding]::UTF8.GetBytes($secret)
$sig      = ConvertTo-B64Url ($hmac.ComputeHash([Text.Encoding]::UTF8.GetBytes("$header.$payload")))
$adminToken   = "$header.$payload.$sig"
$adminHeaders = @{ Authorization = "Bearer $adminToken" }

Write-Host ""
Write-Host "=== STRESS TEST CONFIG ===" -ForegroundColor Cyan
Write-Host "  base          : $Base"
Write-Host "  applicants    : $Applicants"
Write-Host "  offers        : $Offers"
Write-Host "  priorities/ea : $PrioritiesPer  (=> $($Applicants * $PrioritiesPer) total applications)"
Write-Host "  concurrency   : $Concurrency"
Write-Host ""

# Reusable parallel runner. Items are processed in batches; after each batch a live
# progress line prints (count, %, rate, ETA, failures) so long stages aren't silent.
# Each item is handed to $ScriptBlock as $_. Returns the total failure count.
# Requires PowerShell 7+ for -Parallel.
function Invoke-Parallel {
    param(
        [object[]]    $Items,
        [scriptblock] $ScriptBlock,
        [int]         $Throttle,
        [string]      $Label,
        [int]         $OpsPerItem = 1,      # HTTP ops each item performs (for rate math)
        [int]         $BatchSize  = 500     # items per progress tick (lower = earlier feedback)
    )
    $total = $Items.Count
    if ($total -eq 0) { Write-Host "  [$Label] nothing to do"; return 0 }

    $done = 0; $failTot = 0
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    for ($i = 0; $i -lt $total; $i += $BatchSize) {
        $end   = [Math]::Min($i + $BatchSize, $total) - 1
        $batch = @($Items[$i..$end])
        $errs  = $batch | ForEach-Object -ThrottleLimit $Throttle -Parallel $ScriptBlock 2>&1 |
            Where-Object { $_ -is [System.Management.Automation.ErrorRecord] }
        $failTot += @($errs).Count
        $done    += $batch.Count

        $secs = [Math]::Max($sw.Elapsed.TotalSeconds, 0.001)
        $ops  = $done * $OpsPerItem
        $rate = [Math]::Round($ops / $secs, 0)
        $pct  = [Math]::Round(100.0 * $done / $total, 0)
        $eta  = if ($done -lt $total -and $rate -gt 0) {
            [Math]::Round((($total - $done) * $OpsPerItem) / $rate, 1)
        } else { 0 }
        $color = if ($failTot -eq 0) { "Green" } else { "Yellow" }
        Write-Host ("  [{0}] {1}/{2} ({3,3}%)  {4,7} ops/s  elapsed {5,6:N1}s  eta {6,6:N1}s  ({7} failed)" -f `
            $Label, $done, $total, $pct, $rate, $sw.Elapsed.TotalSeconds, $eta, $failTot) -ForegroundColor $color
    }
    $sw.Stop()
    return $failTot
}

if ($PSVersionTable.PSVersion.Major -lt 7) {
    Write-Error "This script needs PowerShell 7+ (ForEach-Object -Parallel). Run with 'pwsh'."
    exit 1
}

# -- Shared pooled HTTP client -------------------------------------------------
# One HttpClient for the whole run, reused across all parallel runspaces (it is
# thread-safe). This pools and keeps connections alive instead of opening a fresh
# socket per request the way Invoke-RestMethod does — without it, Windows runs out
# of ephemeral ports under load (WSAEADDRINUSE) and throughput is dominated by
# connection setup. Capped at $Concurrency connections per server.
$httpHandler = [System.Net.Http.SocketsHttpHandler]::new()
$httpHandler.MaxConnectionsPerServer  = $Concurrency
$httpHandler.PooledConnectionLifetime = [TimeSpan]::FromMinutes(10)
$httpClient = [System.Net.Http.HttpClient]::new($httpHandler)
$httpClient.Timeout = [TimeSpan]::FromSeconds(100)

# Sends a JSON request on the shared client and returns the parsed response (or $null
# for an empty body). Throws on any 4xx/5xx so Invoke-Parallel counts it as a failure.
# Pass $null for $Bearer to send unauthenticated (e.g. /auth/activate).
function Invoke-Json {
    param([object] $Client, [string] $Method, [string] $Uri, [string] $Bearer, [string] $Body)
    $req = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::new($Method), $Uri)
    if ($Bearer) {
        $req.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new("Bearer", $Bearer)
    }
    if ($Body) {
        $req.Content = [System.Net.Http.StringContent]::new($Body, [System.Text.Encoding]::UTF8, "application/json")
    }
    $resp  = $Client.SendAsync($req).GetAwaiter().GetResult()
    $text  = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
    $code  = [int]$resp.StatusCode
    $media = if ($resp.Content.Headers.ContentType) { $resp.Content.Headers.ContentType.MediaType } else { $null }
    $req.Dispose(); $resp.Dispose()
    if ($code -ge 400) { throw "HTTP $code on $Method $Uri : $text" }
    # Only parse JSON responses; endpoints like /auth/activate reply with plain-text "OK".
    if ($text -and $media -eq 'application/json') { return ($text | ConvertFrom-Json) }
    return $null
}
# Stringified function body, injected into each runspace (parent functions aren't
# visible inside ForEach-Object -Parallel otherwise).
$jsonFn = ${function:Invoke-Json}.ToString()

# Nearest-rank percentile over a pre-sorted double[].
function Get-Percentile {
    param([double[]] $Sorted, [double] $P)
    $n = $Sorted.Count
    if ($n -eq 0) { return 0 }
    $rank = [int][Math]::Ceiling($P / 100.0 * $n) - 1
    if ($rank -lt 0) { $rank = 0 } elseif ($rank -ge $n) { $rank = $n - 1 }
    return $Sorted[$rank]
}

# Prints a latency distribution (mean/p50/p95/p99/max) and throughput for a phase. Percentiles are
# used instead of a single mean so a cold-start/warmup tail does not distort the headline number.
function Show-Latency {
    param([object] $Bag, [string] $Label, [double] $WallSecs)
    $samples = @($Bag.ToArray())
    if ($samples.Count -eq 0) { Write-Host "  [$Label] no latency samples"; return }
    $sorted = [double[]]($samples | Sort-Object)
    $mean   = (($sorted | Measure-Object -Sum).Sum) / $sorted.Count
    $tput   = if ($WallSecs -gt 0) { $sorted.Count / $WallSecs } else { 0 }
    Write-Host ("  [{0}] n={1}  mean={2:N1}ms  p50={3:N1}ms  p95={4:N1}ms  p99={5:N1}ms  max={6:N1}ms  throughput={7:N1}/s" -f `
        $Label, $sorted.Count, $mean, (Get-Percentile $sorted 50), (Get-Percentile $sorted 95),
        (Get-Percentile $sorted 99), $sorted[-1], $tput) -ForegroundColor Cyan
}

# =============================================================================
# PRECONDITION 1: register all offers
# =============================================================================
Write-Host "=== Registering $Offers offers ===" -ForegroundColor Cyan
$offerInputs = 1..$Offers | ForEach-Object {
    @{ name = "Offer-$_"; seatLimit = (Get-Random -Minimum 5 -Maximum 50);
       university = "KPI"; faculty = "FICT"; speciality = "Spec-$_"; city = "Kyiv" }
}

# Collect the created offer ids (need them for priorities), so register sequentially-ish
# but parallelized with a thread-safe bag. Per-request latency is captured so offer registration
# (a single POST + Initialize ask) can be compared apples-to-apples with applicant registration.
$offerBag    = [System.Collections.Concurrent.ConcurrentBag[string]]::new()
$offerLatBag = [System.Collections.Concurrent.ConcurrentBag[double]]::new()
$swOff = [System.Diagnostics.Stopwatch]::StartNew()
$null = Invoke-Parallel -Items $offerInputs -Throttle $Concurrency -Label "offers registered" -ScriptBlock {
    ${function:Invoke-Json} = $using:jsonFn
    $client = $using:httpClient
    $body = $_ | ConvertTo-Json -Compress
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $resp = Invoke-Json $client "POST" "$using:Base/admin/offers" $using:adminToken $body
    $sw.Stop()
    ($using:offerLatBag).Add($sw.Elapsed.TotalMilliseconds)
    ($using:offerBag).Add($resp.id)
}
$swOff.Stop()
$offerIds = @($offerBag.ToArray())
Write-Host "  captured $($offerIds.Count) offer ids"
Show-Latency -Bag $offerLatBag -Label "offer register latency" -WallSecs $swOff.Elapsed.TotalSeconds
Write-Host ""

# =============================================================================
# PRECONDITION 2: register + activate all applicants.
# The applicant JWT is minted locally (same HMAC secret the server uses) instead
# of calling POST /auth/login — the server only verifies signature + role + exp,
# so this skips one HTTP round-trip per applicant. Activation is still performed
# to honor the "registered AND activated" precondition.
# =============================================================================
$runId       = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$applicantNs = 1..$Applicants | ForEach-Object { "load_${runId}_$_" }

# Pass A: register only — one POST /admin/applicants per applicant, isolated from activation so
# registration latency/throughput is measured alone and is directly comparable to offer registration.
# Captured latency is the full endpoint cost (relational insert + the synchronous Initialize ask);
# since the insert now commits asynchronously, this number is ask-dominated.
Write-Host "=== Registering $Applicants applicants ===" -ForegroundColor Cyan
$regBag    = [System.Collections.Concurrent.ConcurrentBag[object]]::new()
$regLatBag = [System.Collections.Concurrent.ConcurrentBag[double]]::new()
$swReg = [System.Diagnostics.Stopwatch]::StartNew()
$failReg = Invoke-Parallel -Items $applicantNs -Throttle $Concurrency -Label "applicants registered" -ScriptBlock {
    ${function:Invoke-Json} = $using:jsonFn
    $client   = $using:httpClient
    $username = $_
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $reg = Invoke-Json $client "POST" "$using:Base/admin/applicants" $using:adminToken `
        (@{ username = $username; examScore = [Math]::Round((Get-Random -Minimum 100.0 -Maximum 200.0), 1) } | ConvertTo-Json -Compress)
    $sw.Stop()
    ($using:regLatBag).Add($sw.Elapsed.TotalMilliseconds)
    ($using:regBag).Add([PSCustomObject]@{ username = $username; applicantId = $reg.applicantId; activationToken = $reg.activationToken })
}
$swReg.Stop()
$registered = @($regBag.ToArray())
Write-Host "  $($registered.Count) applicants registered"
Show-Latency -Bag $regLatBag -Label "applicant register latency" -WallSecs $swReg.Elapsed.TotalSeconds
Write-Host ""

# Pass B: activate (sets password + marks active) and mint the applicant JWT locally — untimed setup
# for the load phase, no /auth/login round-trip.
Write-Host "=== Activating $($registered.Count) applicants ===" -ForegroundColor Cyan
$accountBag = [System.Collections.Concurrent.ConcurrentBag[object]]::new()
$failAct = Invoke-Parallel -Items $registered -Throttle $Concurrency -Label "applicants activated" -ScriptBlock {
    ${function:Invoke-Json} = $using:jsonFn
    $client = $using:httpClient
    $acct   = $_
    $base   = $using:Base
    $pwd    = $using:Password
    $secret = $using:secret
    $hdr    = $using:header
    $iat    = $using:now
    $exp    = $using:exp

    Invoke-Json $client "POST" "$base/auth/activate" $null `
        (@{ username = $acct.username; activationToken = $acct.activationToken; password = $pwd } | ConvertTo-Json -Compress) | Out-Null

    $plJson = "{""sub"":""$($acct.applicantId)"",""role"":""APPLICANT"",""iat"":$iat,""exp"":$exp}"
    $plB64  = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($plJson)).TrimEnd('=').Replace('+','-').Replace('/','_')
    $h = New-Object System.Security.Cryptography.HMACSHA256
    $h.Key = [Text.Encoding]::UTF8.GetBytes($secret)
    $tokSig = [Convert]::ToBase64String($h.ComputeHash([Text.Encoding]::UTF8.GetBytes("$hdr.$plB64"))).TrimEnd('=').Replace('+','-').Replace('/','_')
    $token  = "$hdr.$plB64.$tokSig"

    ($using:accountBag).Add([PSCustomObject]@{ username = $acct.username; token = $token })
}
$accounts = @($accountBag.ToArray())
Write-Host "  $($accounts.Count) applicants activated (tokens minted locally)"
Write-Host ""

if ($accounts.Count -eq 0) {
    Write-Error "No applicants ready; aborting before the timed phase."
    exit 1
}

# =============================================================================
# Build the work list (untimed): one unit per applicant, each carrying an ORDERED
# list of offers to apply to. The server enforces in-order priority registration
# (priorityIndex must be the next consecutive value, 1..N), so an applicant's
# priorities must be submitted sequentially — but applicants run in parallel.
# =============================================================================
Write-Host "=== Building application work list ===" -ForegroundColor Cyan
$maxPer = [Math]::Min($PrioritiesPer, $offerIds.Count)
$work = foreach ($acct in $accounts) {
    [PSCustomObject]@{ token = $acct.token; offers = @($offerIds | Get-Random -Count $maxPer) }
}
$work = @($work)
$totalApps = $work.Count * $maxPer
Write-Host "  $($work.Count) applicants x $maxPer priorities = $totalApps applications"
Write-Host ""

# =============================================================================
# TIMED PHASE: applicants run in parallel (up to $Concurrency at once); within an
# applicant, priorities go 1..N in order. Each POST triggers a seat-distribution
# cascade in the actor cluster.
# =============================================================================
Write-Host "=== LOAD: submitting applications (priorities) ===" -ForegroundColor Magenta
$swLoad = [System.Diagnostics.Stopwatch]::StartNew()
$failApps = Invoke-Parallel -Items $work -Throttle $Concurrency -OpsPerItem $maxPer -Label "applications" -ScriptBlock {
    ${function:Invoke-Json} = $using:jsonFn
    $client = $using:httpClient
    $base   = $using:Base
    $unit   = $_
    $idx = 1
    foreach ($offerId in $unit.offers) {
        Invoke-Json $client "POST" "$base/me/priorities" $unit.token `
            (@{ offerId = $offerId; priorityIndex = $idx } | ConvertTo-Json -Compress) | Out-Null
        $idx++
    }
}
$swLoad.Stop()

# =============================================================================
# RESULTS
# =============================================================================
$swTotal.Stop()
$loadSecs = [Math]::Max($swLoad.Elapsed.TotalSeconds, 0.001)
Write-Host ""
Write-Host "=== RESULTS ===" -ForegroundColor Green
Write-Host ("  applications submitted : {0}" -f $totalApps)
Write-Host ("  failed                 : {0}" -f $failApps)
Write-Host ("  load phase wall time   : {0:N2}s" -f $swLoad.Elapsed.TotalSeconds)
Write-Host ("  application throughput  : {0:N1} apps/s" -f ($totalApps / $loadSecs))
Write-Host ("  total run (incl setup) : {0:N2}s" -f $swTotal.Elapsed.TotalSeconds)
Write-Host ""
Write-Host "Note: throughput above measures HTTP accept rate. The seat-distribution cascade" -ForegroundColor DarkGray
Write-Host "continues asynchronously after each POST returns; to measure time-to-settle, trigger" -ForegroundColor DarkGray
Write-Host "POST /admin/archive (freezes + drains to quiescence) and time until it reports COMPLETE." -ForegroundColor DarkGray
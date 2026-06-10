# seed1.ps1 - Fill both offers completely
#   CS students have high scores so if displaced they can bump DE's weakest
#   DE students have lower scores
#
# Dot-source to keep $offer1/$offer2 in scope for seed2.ps1:
#   . .\seed1.ps1
#   .\seed2.ps1

$ErrorActionPreference = "Stop"
$BASE     = "http://localhost:8080"
$PASSWORD = "Pass1234!"

# -- Admin JWT -----------------------------------------------------------------
$secret  = "change-me-in-production"
$now     = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$exp     = $now + 86400

$header  = [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes('{"alg":"HS256","typ":"JWT"}')
).TrimEnd('=').Replace('+', '-').Replace('/', '_')

$payload = [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes(
        "{""sub"":""00000000-0000-0000-0000-000000000001"",""role"":""ADMIN"",""iat"":$now,""exp"":$exp}"
    )
).TrimEnd('=').Replace('+', '-').Replace('/', '_')

$hmac     = New-Object System.Security.Cryptography.HMACSHA256
$hmac.Key = [Text.Encoding]::UTF8.GetBytes($secret)
$sig      = [Convert]::ToBase64String(
    $hmac.ComputeHash([Text.Encoding]::UTF8.GetBytes("$header.$payload"))
).TrimEnd('=').Replace('+', '-').Replace('/', '_')

$adminToken   = "$header.$payload.$sig"
$adminHeaders = @{ Authorization = "Bearer $adminToken" }

# -- Create 2 offers -----------------------------------------------------------
Write-Host ""
Write-Host "=== Creating Offers ===" -ForegroundColor Cyan

$offer1 = Invoke-RestMethod -Uri "$BASE/admin/offers" -Method Post `
    -Headers $adminHeaders -ContentType "application/json" `
    -Body (ConvertTo-Json @{ name = "Computer Science"; seatLimit = 4;
        university = "KPI"; faculty = "FICT"; speciality = "Computer Science"; city = "Kyiv" })

$offer2 = Invoke-RestMethod -Uri "$BASE/admin/offers" -Method Post `
    -Headers $adminHeaders -ContentType "application/json" `
    -Body (ConvertTo-Json @{ name = "Data Engineering"; seatLimit = 4;
        university = "KPI"; faculty = "FICT"; speciality = "Data Engineering"; city = "Kyiv" })

Write-Host "  Offer 1 (CS): id=$($offer1.id)  name=$($offer1.name)  seats=$($offer1.seatLimit)"
Write-Host "  Offer 2 (DE): id=$($offer2.id)  name=$($offer2.name)  seats=$($offer2.seatLimit)"

# -- Register 8 applicants -----------------------------------------------------
# CS students: high scores (80-95) so if displaced they can outcompete DE's weakest (64)
# DE students: lower scores (64-73)
# Both offers fill completely (4/4)
Write-Host ""
Write-Host "=== Registering Applicants ===" -ForegroundColor Cyan

$applicantData = @(
    @{ username = "alice";  examScore = 95.0; firstOffer = "CS" },
    @{ username = "bob";    examScore = 90.0; firstOffer = "CS" },
    @{ username = "carol";  examScore = 85.0; firstOffer = "CS" },
    @{ username = "dave";   examScore = 80.0; firstOffer = "CS" },
    @{ username = "eve";    examScore = 73.0; firstOffer = "DE" },
    @{ username = "frank";  examScore = 70.0; firstOffer = "DE" },
    @{ username = "grace";  examScore = 67.0; firstOffer = "DE" },
    @{ username = "henry";  examScore = 64.0; firstOffer = "DE" }
)

$registered1 = @()
foreach ($a in $applicantData) {
    $body = ConvertTo-Json @{ username = $a.username; examScore = $a.examScore }
    $resp = Invoke-RestMethod -Uri "$BASE/admin/applicants" -Method Post `
        -Headers $adminHeaders -ContentType "application/json" -Body $body
    $registered1 += [PSCustomObject]@{
        id              = $resp.applicantId
        username        = $a.username
        examScore       = $a.examScore
        activationToken = $resp.activationToken
        firstOffer      = $a.firstOffer
    }
    Write-Host "  Registered '$($a.username)'  id=$($resp.applicantId)  score=$($a.examScore)  1st=$($a.firstOffer)  token=$($resp.activationToken)"
}

# -- Activate ------------------------------------------------------------------
Write-Host ""
Write-Host "=== Activating ===" -ForegroundColor Cyan

foreach ($r in $registered1) {
    $body = ConvertTo-Json @{
        username        = $r.username
        activationToken = $r.activationToken
        password        = $PASSWORD
    }
    Invoke-RestMethod -Uri "$BASE/auth/activate" -Method Post `
        -ContentType "application/json" -Body $body | Out-Null
    Write-Host "  Activated '$($r.username)'"
}

# -- Login + add priorities ----------------------------------------------------
Write-Host ""
Write-Host "=== Submitting Priorities ===" -ForegroundColor Cyan

foreach ($r in $registered1) {
    $body    = ConvertTo-Json @{ username = $r.username; password = $PASSWORD }
    $login   = Invoke-RestMethod -Uri "$BASE/auth/login" -Method Post `
        -ContentType "application/json" -Body $body
    $headers = @{ Authorization = "Bearer $($login.token)" }

    if ($r.firstOffer -eq "CS") {
        $first = $offer1.id; $second = $offer2.id
        $label = "CS (p=1) -> DE (p=2)"
    } else {
        $first = $offer2.id; $second = $offer1.id
        $label = "DE (p=1) -> CS (p=2)"
    }

    Invoke-RestMethod -Uri "$BASE/me/priorities" -Method Post `
        -Headers $headers -ContentType "application/json" `
        -Body (ConvertTo-Json @{ offerId = $first;  priorityIndex = 1 }) | Out-Null
    Invoke-RestMethod -Uri "$BASE/me/priorities" -Method Post `
        -Headers $headers -ContentType "application/json" `
        -Body (ConvertTo-Json @{ offerId = $second; priorityIndex = 2 }) | Out-Null

    Write-Host "  '$($r.username)': $label"
}

# -- Summary -------------------------------------------------------------------
Write-Host ""
Write-Host "=== BATCH 1 SUMMARY ===" -ForegroundColor Green
Write-Host ""
Write-Host "OFFERS:"
Write-Host ("  {0,-18} {1,-38} seats={2}" -f "Computer Science", $offer1.id, $offer1.seatLimit)
Write-Host ("  {0,-18} {1,-38} seats={2}" -f "Data Engineering",  $offer2.id, $offer2.seatLimit)
Write-Host ""
Write-Host "APPLICANTS (password for all: $PASSWORD):"
Write-Host ("  {0,-10} {1,-6} {2,-38} {3}" -f "username", "score", "id", "1st priority")
Write-Host ("  {0,-10} {1,-6} {2,-38} {3}" -f "--------", "-----", "--", "------------")
foreach ($r in $registered1) {
    Write-Host ("  {0,-10} {1,-6} {2,-38} {3}" -f $r.username, $r.examScore, $r.id, $r.firstOffer)
}
Write-Host ""
Write-Host "VERIFY (both offers should be full -- ratings are folded into GET /offers/{id}; public, no auth):"
Write-Host "  GET /offers/$($offer1.id)  -- expected ratings: alice(95), bob(90), carol(85), dave(80)"
Write-Host "  GET /offers/$($offer2.id)  -- expected ratings: eve(73), frank(70), grace(67), henry(64)"
@{ csId = $offer1.id; deId = $offer2.id } | ConvertTo-Json | Out-File -FilePath "seed-state.json" -Encoding utf8
Write-Host ""
Write-Host "Run seed2 next: .\seed2.ps1" -ForegroundColor Yellow
# seed2.ps1 - Add one high-scoring applicant to trigger a cascade displacement
# Run after seed1.ps1: .\seed1.ps1 then .\seed2.ps1
#
# Cascade:
#   iris(88) applies CS (p=1) -> CS full, iris(88) > dave(80, lowest CS) -> dave displaced
#   dave(80) falls to DE (p=2) -> DE full, dave(80) > henry(64, lowest DE) -> henry displaced
#   henry(64) falls to CS (p=2) -> CS full, henry(64) < carol(85, lowest CS) -> henry gets no seat
#
# Final state:
#   CS (4/4): iris(88), alice(95), bob(90), carol(85)
#   DE (4/4): dave(80), eve(73), frank(70), grace(67)
#   No seat:  henry(64)

$ErrorActionPreference = "Stop"
$BASE     = "http://localhost:8080"
$PASSWORD = "Pass1234!"

if (-not (Test-Path "seed-state.json")) {
    Write-Error "seed-state.json not found. Run seed1.ps1 first: .\seed1.ps1"
    exit 1
}

$state  = Get-Content "seed-state.json" | ConvertFrom-Json
$csId   = $state.csId
$deId   = $state.deId

Write-Host ""
Write-Host "Using offers from seed1:"
Write-Host "  CS: $csId"
Write-Host "  DE: $deId"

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

# -- Register iris -------------------------------------------------------------
Write-Host ""
Write-Host "=== Registering iris (88) ===" -ForegroundColor Cyan

$body = ConvertTo-Json @{ username = "iris"; examScore = 88.0 }
$resp = Invoke-RestMethod -Uri "$BASE/admin/applicants" -Method Post `
    -Headers $adminHeaders -ContentType "application/json" -Body $body

$iris = [PSCustomObject]@{
    id              = $resp.applicantId
    username        = "iris"
    examScore       = 88.0
    activationToken = $resp.activationToken
}

Write-Host "  Registered '$($iris.username)'  id=$($iris.id)  score=$($iris.examScore)  token=$($iris.activationToken)"

# -- Activate ------------------------------------------------------------------
Write-Host ""
Write-Host "=== Activating ===" -ForegroundColor Cyan

Invoke-RestMethod -Uri "$BASE/auth/activate" -Method Post `
    -ContentType "application/json" `
    -Body (ConvertTo-Json @{
        username        = $iris.username
        activationToken = $iris.activationToken
        password        = $PASSWORD
    }) | Out-Null
Write-Host "  Activated 'iris'"

# -- Login + add priorities ----------------------------------------------------
Write-Host ""
Write-Host "=== Submitting Priorities ===" -ForegroundColor Cyan

$login   = Invoke-RestMethod -Uri "$BASE/auth/login" -Method Post `
    -ContentType "application/json" `
    -Body (ConvertTo-Json @{ username = $iris.username; password = $PASSWORD })
$headers = @{ Authorization = "Bearer $($login.token)" }

Invoke-RestMethod -Uri "$BASE/me/priorities" -Method Post `
    -Headers $headers -ContentType "application/json" `
    -Body (ConvertTo-Json @{ offerId = $csId; priorityIndex = 1 }) | Out-Null
Invoke-RestMethod -Uri "$BASE/me/priorities" -Method Post `
    -Headers $headers -ContentType "application/json" `
    -Body (ConvertTo-Json @{ offerId = $deId; priorityIndex = 2 }) | Out-Null

Write-Host "  'iris': CS (p=1) -> DE (p=2)"

# -- Summary -------------------------------------------------------------------
Write-Host ""
Write-Host "=== SUMMARY ===" -ForegroundColor Green
Write-Host ""
Write-Host "  iris (88): id=$($iris.id)  password=$PASSWORD"
Write-Host ""
Write-Host "VERIFY cascade displacement (ratings folded into GET /offers/{id}; public, no auth):"
Write-Host "  GET /offers/$csId"
Write-Host "  Expected CS ratings: iris(88), alice(95), bob(90), carol(85)  [dave(80) displaced]"
Write-Host ""
Write-Host "  GET /offers/$deId"
Write-Host "  Expected DE ratings: dave(80), eve(73), frank(70), grace(67)  [henry(64) displaced]"
Write-Host ""
Write-Host "  henry(64): tried CS as fallback but score too low to displace anyone -> no seat" -ForegroundColor Red
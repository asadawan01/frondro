# gen-proto.ps1 - PowerShell 5.1 sibling of gen-proto.sh (MVP-M1-P01 D12; three generated roots since L2-M3-P02).
# Usage: gen-proto.ps1 [-Check [-Root <path>]]
#
# buf.gen.yaml writes three generated roots, each committed (L2-M3-P02 D19):
#   packages/generated-proto          Go: protoc-gen-go through `go run` (go.mod)
#   apps/sre-agent/src/observability  sre/v1 Python: grpcio-tools' compiler and mypy-protobuf (apps/sre-agent/uv.lock)
#   apps/web/src/gen                  sre/v1 TypeScript: protoc-gen-es (apps/web/pnpm-lock.yaml)
# buf.gen.yaml runs `uv` and `node` from PATH. Both, an in-sync apps/sre-agent/.venv (`make python-deps`) and
# apps/web/node_modules (`make web-deps`) are checked first and never installed (L2-M3-P02 D22).
#
#   (no arguments)  generate into a temp dir and, only when that succeeds, replace each generated root with
#                   its fresh copy (L2-M3-P02 D12)
#   -Check          generate into a temp dir and compare each generated root against <Root>/<root> (default
#                   Root ., the repo root): the relative file sets in both directions, then the SHA-256 of
#                   every common file, skipping any path with a __pycache__ segment.
#                   Never touches git, never writes the tree (MVP-M1-P01 D2).
#
# Exit codes and the failure text match gen-proto.sh exactly:
#   0 ok / fresh - 1 stale or hand-edited - 2 a tool or tree missing, generation failed, bad arguments.
# $env:BUF names the buf binary (default: buf).
# Run with: powershell -NoProfile -ExecutionPolicy Bypass -File scripts/gen-proto.ps1 -Check
param(
    [switch]$Check,
    [string]$Root = ''
)

$ErrorActionPreference = 'Stop'

$roots = @('packages/generated-proto', 'apps/sre-agent/src/observability', 'apps/web/src/gen')

function Get-RelativeFileSet([string]$Base) {
    $full = (Get-Item -LiteralPath $Base -Force).FullName.TrimEnd('\', '/')
    $set = @{}
    Get-ChildItem -LiteralPath $full -Recurse -File -Force | ForEach-Object {
        $rel = $_.FullName.Substring($full.Length + 1).Replace('\', '/')
        if ($rel -notmatch '(^|/)__pycache__/') { $set[$rel] = $_.FullName }
    }
    return $set
}

function Test-Application([string]$Name) {
    return [bool](Get-Command $Name -CommandType Application -ErrorAction SilentlyContinue)
}

# The first unmet prerequisite's message, or '' when all are met (gen-proto.sh's order and texts).
function Get-PrecheckFailure {
    if (-not (Test-Application 'uv')) {
        return 'gen-proto: uv not found on PATH - the Python generators run through it (install uv 0.10.8)'
    }
    # Before any `uv run`: with no .venv, `uv run --no-sync` would create an empty one in the tree.
    if (-not (Test-Path -LiteralPath 'apps/sre-agent/.venv' -PathType Container)) {
        return "gen-proto: apps/sre-agent/.venv is missing - run 'make python-deps' first"
    }
    # Continue, not Stop: Windows PowerShell turns a redirected native stderr line into a terminating error.
    $ErrorActionPreference = 'Continue'
    & uv --directory apps/sre-agent sync --locked --offline --check 2>&1 | Out-Null
    $synced = $LASTEXITCODE -eq 0
    $ErrorActionPreference = 'Stop'
    if (-not $synced) {
        return "gen-proto: apps/sre-agent/uv.lock or .venv is stale - run 'uv lock' there if pyproject.toml changed, then 'make python-deps'"
    }
    if (-not (Test-Application 'node')) {
        return 'gen-proto: node not found on PATH - protoc-gen-es runs on it (install Node >= 22)'
    }
    if (-not (Test-Path -LiteralPath 'apps/web/node_modules/@bufbuild/protoc-gen-es' -PathType Container)) {
        return "gen-proto: apps/web/node_modules/@bufbuild/protoc-gen-es is missing - run 'make web-deps' first"
    }
    return ''
}

$usage = 'usage: gen-proto.ps1 [-Check [-Root <path>]]'
if ($args.Count -gt 0 -or ((-not $Check) -and $Root -ne '')) {
    [Console]::Error.WriteLine($usage)
    exit 2
}
if ($Root -eq '') { $Root = '.' }

$buf = [Environment]::GetEnvironmentVariable('BUF')
if ([string]::IsNullOrEmpty($buf)) { $buf = 'buf' }

$code = 0
$tmp = $null
Push-Location -LiteralPath (Join-Path $PSScriptRoot '..')
try {
    $precheck = ''
    if (-not (Test-Application $buf)) {
        $precheck = "gen-proto: $buf not found on PATH (install: go install github.com/bufbuild/buf/cmd/buf@v1.73.0)"
    }
    else {
        $precheck = Get-PrecheckFailure
    }
    if ($precheck -ne '') {
        [Console]::Error.WriteLine($precheck)
        $code = 2
    }
    elseif (-not $Check) {
        $tmp = Join-Path ([IO.Path]::GetTempPath()) ('gen-proto-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Path $tmp | Out-Null
        Write-Output "==> $buf generate -o <tmp>; replace the generated roots"
        & $buf generate -o $tmp
        if ($LASTEXITCODE -ne 0) {
            $code = 2
        }
        else {
            $missing = @($roots | Where-Object { -not (Test-Path -LiteralPath (Join-Path $tmp $_) -PathType Container) })
            if ($missing.Count -gt 0) {
                [Console]::Error.WriteLine("gen-proto: buf generate wrote no $($missing[0])")
                $code = 2
            }
            else {
                foreach ($r in $roots) {
                    if (Test-Path -LiteralPath $r) { Remove-Item -LiteralPath $r -Recurse -Force }
                    $parent = Split-Path -Parent $r
                    if (-not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Path $parent | Out-Null }
                    Copy-Item -LiteralPath (Join-Path $tmp $r) -Destination $r -Recurse
                }
            }
        }
    }
    else {
        $tmp = Join-Path ([IO.Path]::GetTempPath()) ('gen-proto-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Path $tmp | Out-Null
        Write-Output "==> $buf generate -o <tmp>; compare <tmp>/<root> $Root/<root> for each generated root, skipping __pycache__"
        & $buf generate -o $tmp
        if ($LASTEXITCODE -ne 0) {
            $code = 2
        }
        else {
            # Every root is compared, so one run reports all drift; a missing side is drift too.
            $drift = @()
            foreach ($r in $roots) {
                $gen = Join-Path $tmp $r
                $dir = Join-Path $Root $r
                if (-not (Test-Path -LiteralPath $gen -PathType Container)) {
                    $drift += "${r}: not in generated output"
                    continue
                }
                if (-not (Test-Path -LiteralPath $dir -PathType Container)) {
                    $drift += "${r}: missing directory: $dir"
                    continue
                }
                $want = Get-RelativeFileSet $gen
                $have = Get-RelativeFileSet $dir
                foreach ($rel in ($want.Keys | Sort-Object)) {
                    if (-not $have.ContainsKey($rel)) { $drift += "${r}: only in generated output: $rel" }
                    elseif ((Get-FileHash -Algorithm SHA256 -LiteralPath $want[$rel]).Hash -ne (Get-FileHash -Algorithm SHA256 -LiteralPath $have[$rel]).Hash) {
                        $drift += "${r}: differs: $rel"
                    }
                }
                foreach ($rel in ($have.Keys | Sort-Object)) {
                    if (-not $want.ContainsKey($rel)) { $drift += "${r}: only in ${dir}: $rel" }
                }
            }
            if ($drift.Count -gt 0) {
                $drift | ForEach-Object { Write-Output $_ }
                [Console]::Error.WriteLine("gen-proto: generated code in $Root is stale or hand-edited - run 'make proto' and commit the result")
                $code = 1
            }
            else {
                Write-Output "gen-proto: generated code in $Root is fresh"
            }
        }
    }
}
finally {
    Pop-Location
    if ($tmp -and (Test-Path -LiteralPath $tmp)) {
        Remove-Item -LiteralPath $tmp -Recurse -Force
    }
}
exit $code

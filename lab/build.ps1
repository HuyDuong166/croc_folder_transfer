param([string]$GoExecutable = 'go')
$studyRoot = Split-Path -Parent $PSScriptRoot
$studyBin = Join-Path $studyRoot 'bin'
New-Item -ItemType Directory -Path $studyBin -Force -ErrorAction Stop | Out-Null
$studyBuilds = @(
    @{ Source = 'croc5'; Output = 'croc5.exe' },
    @{ Source = 'croc-original-v11.6.5'; Output = 'croc-original.exe' }
)
foreach ($studyBuild in $studyBuilds) {
    Push-Location -LiteralPath (Join-Path $studyRoot ('source\' + $studyBuild.Source))
    try {
        & $GoExecutable build -buildvcs=false -o (Join-Path $studyBin $studyBuild.Output) .
        if ($LASTEXITCODE -ne 0) { throw ('Go build failed for ' + $studyBuild.Source) }
    } finally {
        Pop-Location
    }
}
& (Join-Path $studyBin 'croc5.exe') --version
& (Join-Path $studyBin 'croc-original.exe') --version

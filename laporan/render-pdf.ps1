param(
    [string] $Browser,
    [string] $Output = (Join-Path $PSScriptRoot 'laporan.pdf')
)

$ErrorActionPreference = 'Stop'
$source = Join-Path $PSScriptRoot 'laporan.html'
if (-not $Browser) {
    $choices = @(
        (Join-Path $env:ProgramFiles 'Google\Chrome\Application\chrome.exe'),
        (Join-Path ${env:ProgramFiles(x86)} 'Microsoft\Edge\Application\msedge.exe')
    )
    $Browser = $choices | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
}
if (-not $Browser) {
    throw 'Lokasi Chrome atau Edge belum ditemukan. Gunakan parameter -Browser.'
}

$tempRoot = [System.IO.Path]::GetFullPath([System.IO.Path]::GetTempPath())
$renderDir = Join-Path $tempRoot ('gempa-render-' + [guid]::NewGuid().ToString('N'))
New-Item -Path $renderDir -ItemType Directory | Out-Null
try {
    $profile = Join-Path $renderDir 'profile'
    $rendered = Join-Path $renderDir 'laporan.pdf'
    $uri = [System.Uri]::new((Resolve-Path -LiteralPath $source).Path).AbsoluteUri
    $arguments = @(
        '--headless', '--disable-gpu', '--no-pdf-header-footer',
        ('--user-data-dir="' + $profile + '"'),
        ('--print-to-pdf="' + $rendered + '"'),
        ('"' + $uri + '"')
    )
    $browserProcess = Start-Process -FilePath $Browser -ArgumentList $arguments -WindowStyle Hidden -PassThru
    if (-not $browserProcess.WaitForExit(50000)) {
        $browserProcess.Kill()
        throw 'Ekspor PDF melampaui 50 detik.'
    }
    if ($browserProcess.ExitCode -ne 0 -or -not (Test-Path -LiteralPath $rendered -PathType Leaf)) {
        throw 'Browser gagal menghasilkan PDF.'
    }
    Move-Item -LiteralPath $rendered -Destination $Output -Force
    Get-Item -LiteralPath $Output
} finally {
    if (Test-Path -LiteralPath $renderDir) {
        $resolved = (Resolve-Path -LiteralPath $renderDir).Path
        if ([System.IO.Path]::GetDirectoryName($resolved) -eq $tempRoot.TrimEnd('\')) {
            Remove-Item -LiteralPath $resolved -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}

param([switch]$Cargar, [switch]$ConfigurarDagster)

$ErrorActionPreference = 'Stop'
$directorio = Join-Path $env:LOCALAPPDATA 'DagsterDipresMinIO'
$binario = Join-Path $directorio 'bin\minio.exe'
$credencialMinio = Join-Path $directorio 'credencial.xml'
$archivoPid = Join-Path $directorio 'minio.pid'
$almacen = Join-Path $directorio 'objetos'
$endpoint = '127.0.0.1:9000'
$health = "http://$endpoint/minio/health/live"
if (-not (Test-Path -LiteralPath $binario -PathType Leaf)) {
    throw "MinIO no está instalado en $binario"
}

if (-not (Test-Path -LiteralPath $credencialMinio -PathType Leaf)) {
    $claveGenerada = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $cuenta = [PSCredential]::new('dipres-admin', (ConvertTo-SecureString $claveGenerada -AsPlainText -Force))
    $cuenta | Export-Clixml -LiteralPath $credencialMinio
}
$cuenta = Import-Clixml -LiteralPath $credencialMinio
$entornoMinio = @{
    MINIO_ROOT_USER = $cuenta.UserName
    MINIO_ROOT_PASSWORD = $cuenta.GetNetworkCredential().Password
    DIPRES_MINIO_ENDPOINT = $endpoint
}

$proceso = $null
if (Test-Path -LiteralPath $archivoPid -PathType Leaf) {
    $idMinio = [int](Get-Content -LiteralPath $archivoPid -Raw)
    $proceso = Get-Process -Id $idMinio -ErrorAction SilentlyContinue
    if ($proceso -and $proceso.Path -ne $binario) { $proceso = $null }
}
if (-not $proceso) {
    if (Get-NetTCPConnection -State Listen -LocalPort 9000,9001 -ErrorAction SilentlyContinue) {
        throw 'El puerto 9000 o 9001 está ocupado. Revisa el proceso antes de iniciar MinIO.'
    }
    New-Item -ItemType Directory -Force -Path $almacen | Out-Null
    $opcionesServidor = @{
        FilePath = $binario
        WindowStyle = 'Hidden'
        PassThru = $true
        ArgumentList = @('--quiet','server','--address',$endpoint,'--console-address','127.0.0.1:9001',('"{0}"' -f $almacen))
        Environment = $entornoMinio
        RedirectStandardOutput = Join-Path $directorio 'minio.stdout.log'
        RedirectStandardError = Join-Path $directorio 'minio.stderr.log'
    }
    $proceso = Start-Process @opcionesServidor
    Set-Content -LiteralPath $archivoPid -Value $proceso.Id
}

$listo = $false
for ($intento = 0; $intento -lt 30; $intento++) {
    $proceso.Refresh()
    if ($proceso.HasExited) {
        throw "MinIO terminó al iniciar. Revisa $directorio\minio.stderr.log."
    }
    try {
        $listo = (Invoke-WebRequest -Uri $health -TimeoutSec 2).StatusCode -eq 200
        if ($listo) { break }
    } catch {
        Start-Sleep -Milliseconds 500
    }
}
if (-not $listo) { throw 'MinIO no respondió al control de disponibilidad.' }
Write-Output 'MinIO local disponible en http://127.0.0.1:9001'

if ($Cargar -or $ConfigurarDagster) {
    $argumentosMinio = @('run','--locked','python','cargar_minio.py')
    if ($ConfigurarDagster) {
        $archivoDagster = Join-Path $directorio 'dagster.xml'
        if (-not (Test-Path -LiteralPath $archivoDagster -PathType Leaf)) {
            $claveDagster = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(20))
            $usuarioDagster = [PSCredential]::new('dipres-dagster', (ConvertTo-SecureString $claveDagster -AsPlainText -Force))
            $usuarioDagster | Export-Clixml -LiteralPath $archivoDagster
        }
        $entornoMinio.DIPRES_MINIO_CLAVE_DAGSTER = (Import-Clixml -LiteralPath $archivoDagster).GetNetworkCredential().Password
        $argumentosMinio += '--configurar-dagster'
    }
    $opcionesCarga = @{
        FilePath = (Get-Command uv -CommandType Application).Source
        NoNewWindow = $true
        PassThru = $true
        Wait = $true
        WorkingDirectory = $PSScriptRoot
        Environment = $entornoMinio
        ArgumentList = $argumentosMinio
    }
    $carga = Start-Process @opcionesCarga
    if ($carga.ExitCode -ne 0) { exit $carga.ExitCode }
    if ($Cargar -and $ConfigurarDagster) {
        $opcionesCarga.ArgumentList = @('run','--locked','python','cargar_minio.py')
        $carga = Start-Process @opcionesCarga
    }
    exit $carga.ExitCode
}

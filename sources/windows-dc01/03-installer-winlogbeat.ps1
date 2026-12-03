# =====================================================================
#  DC01 — Étape 3 : installation de Winlogbeat (service Windows)
#  PowerShell en administrateur. winlogbeat.yml doit être dans le même dossier.
# =====================================================================
$Version = "8.15.3"
$Zip     = "$env:TEMP\winlogbeat.zip"
$Dest    = "C:\Program Files\Winlogbeat"

# 1. Téléchargement depuis le site officiel Elastic
#    (si le DC n'a pas Internet : télécharger le zip sur le PC hôte et le copier)
Invoke-WebRequest -Uri "https://artifacts.elastic.co/downloads/beats/winlogbeat/winlogbeat-$Version-windows-x86_64.zip" -OutFile $Zip

# 2. Extraction
Expand-Archive -Path $Zip -DestinationPath "C:\Program Files" -Force
if (Test-Path $Dest) { Remove-Item $Dest -Recurse -Force }
Rename-Item "C:\Program Files\winlogbeat-$Version-windows-x86_64" $Dest

# 3. Notre configuration
Copy-Item "$PSScriptRoot\winlogbeat.yml" "$Dest\winlogbeat.yml" -Force

# 4. Installation du service
Set-Location $Dest
PowerShell.exe -ExecutionPolicy Bypass -File .\install-service-winlogbeat.ps1

# 5. Tests : syntaxe puis connexion à Logstash (BIGDATA01 doit être démarré)
.\winlogbeat.exe test config  -c .\winlogbeat.yml -e
.\winlogbeat.exe test output  -c .\winlogbeat.yml -e

# 6. Démarrage
Start-Service winlogbeat
Get-Service winlogbeat
# Journaux de Winlogbeat : C:\ProgramData\winlogbeat\logs\

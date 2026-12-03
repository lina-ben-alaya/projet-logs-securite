# =====================================================================
#  DC01 — Étape 1 : réseau, nom, rôle AD DS + DNS, création de la forêt
#  Exécuter dans PowerShell en ADMINISTRATEUR, section par section.
# =====================================================================

# ---------- 1A. IP statique sur la carte "réseau privé hôte" ----------
# Repérer le nom de la carte : Get-NetAdapter
$Carte = "Ethernet 2"     # <-- À ADAPTER (la carte du réseau 192.168.56.0/24)
New-NetIPAddress -InterfaceAlias $Carte -IPAddress 192.168.56.10 -PrefixLength 24
Set-DnsClientServerAddress -InterfaceAlias $Carte -ServerAddresses 127.0.0.1

# ---------- 1B. Renommer la machine puis redémarrer ----------
Rename-Computer -NewName "DC01" -Restart

# ===================== après le redémarrage =====================

# ---------- 1C. Installer le rôle AD DS ----------
Install-WindowsFeature AD-Domain-Services -IncludeManagementTools

# ---------- 1D. Créer la forêt lab.local (redémarre automatiquement) ----------
Install-ADDSForest `
    -DomainName "lab.local" `
    -DomainNetbiosName "LAB" `
    -InstallDns `
    -SafeModeAdministratorPassword (Read-Host -AsSecureString "Mot de passe DSRM (fictif, labo)") `
    -Force

# ---------- 1E. (après redémarrage) DC01 = source de temps du labo ----------
# Si le labo n'a pas Internet, le DC utilise son horloge locale : c'est suffisant,
# l'important est que WEB01 et BIGDATA01 se synchronisent dessus.
w32tm /config /manualpeerlist:"pool.ntp.org" /syncfromflags:manual /reliable:yes /update
Restart-Service w32time
w32tm /query /status

# Autoriser NTP (UDP 123) pour WEB01 / BIGDATA01
New-NetFirewallRule -DisplayName "NTP Lab" -Direction Inbound -Protocol UDP -LocalPort 123 `
    -RemoteAddress 192.168.56.0/24 -Action Allow

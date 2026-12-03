# =====================================================================
#  DC01 — Étape 2 : OU, comptes et groupes de test, verrouillage, audit
#  PowerShell en administrateur du domaine. Comptes 100 % fictifs.
# =====================================================================
Import-Module ActiveDirectory
$Domaine = "DC=lab,DC=local"

# ---------- 2A. Unité d'organisation ----------
New-ADOrganizationalUnit -Name "Lab" -Path $Domaine -ProtectedFromAccidentalDeletion $false
$OU = "OU=Lab,$Domaine"

# ---------- 2B. Groupes ----------
New-ADGroup -Name "GG_Lab_Utilisateurs" -GroupScope Global -GroupCategory Security -Path $OU
New-ADGroup -Name "GG_Lab_Admins"       -GroupScope Global -GroupCategory Security -Path $OU

# ---------- 2C. Utilisateurs de test ----------
# Un seul mot de passe de test pour tous (fictif, à ne réutiliser nulle part)
$Mdp = Read-Host -AsSecureString "Mot de passe des comptes de test"
foreach ($u in @("alice", "bob", "charlie", "dave")) {
    New-ADUser -Name $u -SamAccountName $u -UserPrincipalName "$u@lab.local" `
        -Path $OU -AccountPassword $Mdp -Enabled $true -PasswordNeverExpires $true
    Add-ADGroupMember -Identity "GG_Lab_Utilisateurs" -Members $u
}
Get-ADUser -Filter * -SearchBase $OU | Select-Object Name, Enabled

# ---------- 2D. Stratégie de verrouillage (génère l'événement 4740) ----------
Set-ADDefaultDomainPasswordPolicy -Identity lab.local `
    -LockoutThreshold 5 `
    -LockoutDuration 00:10:00 `
    -LockoutObservationWindow 00:10:00
Get-ADDefaultDomainPasswordPolicy

# ---------- 2E. Stratégie d'audit avancée ----------
# Méthode RECOMMANDÉE (à montrer en capture dans le rapport) : GPO
#   gpmc.msc > Default Domain Controllers Policy > Modifier >
#   Configuration ordinateur > Stratégies > Paramètres Windows > Paramètres de sécurité >
#   Configuration avancée de la stratégie d'audit > Stratégies d'audit :
#     - Ouverture de session de compte : Valider les informations d'identification (Succès+Échec)
#                                        Service d'authentification Kerberos (Succès+Échec)
#     - Ouverture/fermeture de session : Ouvrir la session (Succès+Échec)
#                                        Verrouillage du compte (Succès+Échec)
#     - Gestion des comptes : Gestion des comptes d'utilisateur (Succès+Échec)
#                             Gestion des groupes de sécurité (Succès+Échec)
#   puis : gpupdate /force
#
# Méthode RAPIDE équivalente (GUID = indépendant de la langue de Windows) :
$Sous = @{
    "Ouvrir la session"                    = "{0CCE9215-69AE-11D9-BED3-505054503030}"  # 4624/4625
    "Verrouillage du compte"               = "{0CCE9217-69AE-11D9-BED3-505054503030}"  # 4625 (verrouillé)
    "Validation des identifiants"          = "{0CCE923F-69AE-11D9-BED3-505054503030}"  # 4776
    "Service d'authentification Kerberos"  = "{0CCE9242-69AE-11D9-BED3-505054503030}"  # 4768/4771
    "Gestion des comptes d'utilisateur"    = "{0CCE9235-69AE-11D9-BED3-505054503030}"  # 4720/4726/4740/4767
    "Gestion des groupes de sécurité"      = "{0CCE9237-69AE-11D9-BED3-505054503030}"  # 4728/4732/4756
}
foreach ($k in $Sous.Keys) {
    auditpol /set /subcategory:"$($Sous[$k])" /success:enable /failure:enable | Out-Null
    Write-Host "Audit activé : $k"
}
gpupdate /force

# ---------- 2F. Vérification ----------
auditpol /get /category:*
# Derniers événements de sécurité intéressants :
Get-WinEvent -FilterHashtable @{LogName='Security'; Id=4624,4625,4740,4771} -MaxEvents 20 |
    Select-Object TimeCreated, Id, @{n='Message';e={$_.Message.Split("`n")[0]}}

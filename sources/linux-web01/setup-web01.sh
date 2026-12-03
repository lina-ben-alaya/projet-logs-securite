#!/usr/bin/env bash
# =====================================================================
#  Installation de WEB01 (Ubuntu Server 22.04/24.04) — serveur Web Apache
#  + SSH + rsyslog + chrony + Filebeat.
#  Usage :  sudo bash setup-web01.sh     (filebeat.yml dans le même dossier)
# =====================================================================
set -euo pipefail
cd "$(dirname "$0")"
DC_IP=192.168.56.10
ELASTIC_VERSION=8.15.3

hostnamectl set-hostname web01

apt-get update
apt-get install -y apache2 openssh-server rsyslog chrony curl gnupg apt-transport-https ufw

# --- Synchronisation de l'horloge sur DC01 ---------------------------------
mkdir -p /etc/chrony/sources.d
echo "server ${DC_IP} iburst prefer" > /etc/chrony/sources.d/dc01.sources
systemctl restart chrony

# --- Site Web de test --------------------------------------------------------
cat > /var/www/html/index.html <<'EOF'
<!doctype html><html lang="fr"><head><meta charset="utf-8"><title>Intranet Lab</title></head>
<body><h1>Intranet du laboratoire</h1>
<ul><li><a href="/produits.html">Produits</a></li><li><a href="/contact.html">Contact</a></li>
<li><a href="/login.html">Connexion</a></li></ul></body></html>
EOF
for p in produits contact login; do
  echo "<!doctype html><html><head><meta charset=\"utf-8\"><title>$p</title></head><body><h1>Page $p</h1><a href=\"/\">Accueil</a></body></html>" \
    > /var/www/html/$p.html
done
systemctl enable --now apache2

# --- SSH : authentification par mot de passe autorisée (nécessaire au test T3) ---
# "01-" pour passer avant 50-cloud-init.conf (la 1re valeur lue l'emporte)
mkdir -p /etc/ssh/sshd_config.d
cat > /etc/ssh/sshd_config.d/01-lab.conf <<'EOF'
PasswordAuthentication yes
MaxAuthTries 3
LogLevel INFO
EOF
systemctl restart ssh

# Compte de test fictif (le mot de passe est à définir à la main)
id labuser >/dev/null 2>&1 || adduser --disabled-password --gecos "Compte de test" labuser
echo ">>> Définir le mot de passe de test :  sudo passwd labuser"

# --- Filebeat ------------------------------------------------------------------
curl -fsSL https://artifacts.elastic.co/GPG-KEY-elasticsearch | gpg --dearmor --yes -o /usr/share/keyrings/elastic.gpg
echo "deb [signed-by=/usr/share/keyrings/elastic.gpg] https://artifacts.elastic.co/packages/8.x/apt stable main" \
  > /etc/apt/sources.list.d/elastic-8.x.list
apt-get update
apt-get install -y filebeat=${ELASTIC_VERSION}
apt-mark hold filebeat

install -o root -g root -m 600 filebeat.yml /etc/filebeat/filebeat.yml
filebeat test config -c /etc/filebeat/filebeat.yml
systemctl enable --now filebeat

# --- Pare-feu : seulement SSH et HTTP ----------------------------------------------
ufw allow 22/tcp
ufw allow 80/tcp
ufw --force enable

echo
echo "Vérifications :"
echo "  sudo filebeat test output          # doit afficher 'talk to server... OK'"
echo "  sudo tail -f /var/log/apache2/access.log /var/log/auth.log"

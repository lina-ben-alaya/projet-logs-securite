#!/usr/bin/env bash
# =====================================================================
#  Préparation de BIGDATA01 (Ubuntu Server 22.04/24.04) — à lancer en root
#  sudo bash setup-bigdata01.sh
# =====================================================================
set -euo pipefail
LAB_NET=192.168.56.0/24
DC_IP=192.168.56.10

hostnamectl set-hostname bigdata01

apt-get update
apt-get install -y docker.io docker-compose-v2 chrony curl ufw
systemctl enable --now docker
usermod -aG docker "${SUDO_USER:-$USER}" || true   # se reconnecter ensuite

# Elasticsearch exige ce paramètre noyau
echo "vm.max_map_count=262144" > /etc/sysctl.d/99-elasticsearch.conf
sysctl --system

# Synchronisation d'horloge sur le contrôleur de domaine (cohérence des dates)
mkdir -p /etc/chrony/sources.d
echo "server ${DC_IP} iburst prefer" > /etc/chrony/sources.d/dc01.sources
systemctl restart chrony

# Pare-feu : SSH + Beats (5044) + Kibana (5601) depuis le réseau du labo uniquement.
# NB : Docker contourne UFW pour les ports publiés ; c'est pourquoi 9200/9042/4040
#      sont liés à 127.0.0.1 dans docker-compose.yml.
ufw allow 22/tcp
ufw allow from ${LAB_NET} to any port 5044 proto tcp
ufw allow from ${LAB_NET} to any port 5601 proto tcp
ufw --force enable

echo "OK. Déconnectez-vous/reconnectez-vous pour utiliser docker sans sudo."

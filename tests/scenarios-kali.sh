#!/usr/bin/env bash
# =====================================================================
#  Scénarios de test T1..T6 (section 8 du cahier des charges)
#  Poste : KALI (192.168.56.50) — UNIQUEMENT contre les machines du labo.
#  Prérequis : sudo apt install -y sshpass smbclient curl
#
#  Usage :  ./scenarios-kali.sh t1|t2|t3|t4|t5|t6-ad|t6-ssh|t6-http|t6-r4|tout
#  Les mots de passe VALIDES sont demandés à l'exécution (jamais écrits ici).
# =====================================================================
set -uo pipefail
WEB=192.168.56.20
DC=192.168.56.10
DOMAINE=LAB
MAUVAIS="MotDePasseFaux!"

pause() { echo "   ... attente ${1}s"; sleep "$1"; }
titre() { echo; echo "=================== $* ==================="; date -u +"Heure UTC : %H:%M:%S"; }

ad_login() {  # $1=utilisateur $2=mot de passe -> 4624 (succès) ou 4625 (échec) sur DC01
  smbclient -L "//${DC}" -U "${DOMAINE}/${1}%${2}" -m SMB3 >/dev/null 2>&1 \
    && echo "   ${1} : connexion AD RÉUSSIE" || echo "   ${1} : connexion AD ÉCHOUÉE"
}

t1() { titre "T1 - Accès Web"
  for p in / /produits.html /contact.html /login.html /; do
    curl -s -o /dev/null -w "   GET $p -> %{http_code}\n" "http://${WEB}${p}"
  done
  echo "Attendu : http_request (200) dans Kibana / events_by_source_day(apache_access)"; }

t2() { titre "T2 - Erreur HTTP 404"
  curl -s -o /dev/null -w "   GET /page-inexistante-test-T2 -> %{http_code}\n" "http://${WEB}/page-inexistante-test-T2"
  echo "Attendu : type_evenement=http_client_error, http_status=404"; }

t3() { titre "T3 - Échecs SSH (3 tentatives)"
  for i in 1 2 3; do
    sshpass -p "${MAUVAIS}${i}" ssh -o StrictHostKeyChecking=no -o PubkeyAuthentication=no \
      -o PreferredAuthentications=password -o NumberOfPasswordPrompts=1 -o ConnectTimeout=5 \
      "labuser@${WEB}" exit 2>/dev/null
    echo "   tentative $i envoyée"
  done
  echo "Attendu : type_evenement=ssh_failed, adresse_ip=IP de Kali"; }

t4() { titre "T4 - Échec AD (2 tentatives, sous le seuil de verrouillage)"
  ad_login alice "$MAUVAIS"; ad_login alice "$MAUVAIS"
  echo "Attendu : event_code=4625 -> auth_failed sur dc01"; }

t5() { titre "T5 - Succès AD"
  read -rsp "   Mot de passe de test de 'alice' : " MDP; echo
  ad_login alice "$MDP"
  echo "Attendu : event_code=4624 -> auth_success, distinct de 4625"; }

t6_ad() { titre "T6 / R1 - Brute force AD (6 échecs sur charlie)"
  for i in $(seq 1 6); do ad_login charlie "${MAUVAIS}${i}"; done
  echo "Attendu : alerte R1_AD_BRUTE_FORCE (cle=charlie) + événement 4740 account_lockout"
  echo "Déverrouiller ensuite sur DC01 : Unlock-ADAccount charlie"; }

t6_ssh() { titre "T6 / R2 - Brute force SSH (8 échecs)"
  for i in $(seq 1 8); do
    sshpass -p "${MAUVAIS}${i}" ssh -o StrictHostKeyChecking=no -o PubkeyAuthentication=no \
      -o PreferredAuthentications=password -o NumberOfPasswordPrompts=1 -o ConnectTimeout=5 \
      "labuser@${WEB}" exit 2>/dev/null
  done
  echo "Attendu : alerte R2_SSH_BRUTE_FORCE (cle=IP de Kali)"; }

t6_http() { titre "T6 / R3 - Pic d'erreurs HTTP (30 URL inexistantes)"
  for i in $(seq 1 30); do curl -s -o /dev/null "http://${WEB}/admin-test-${i}.php"; done
  echo "Attendu : alerte R3_HTTP_ERROR_SPIKE (cle=IP de Kali)"; }

t6_r4() { titre "T6 / R4 - Succès après échecs (bob : 3 échecs puis succès)"
  read -rsp "   Mot de passe de test de 'bob' : " MDP; echo
  for i in 1 2 3; do ad_login bob "${MAUVAIS}${i}"; done
  pause 2
  ad_login bob "$MDP"
  echo "Attendu : alerte R4_SUCCESS_AFTER_FAILURES (cle=bob), severite=critical"; }

case "${1:-}" in
  t1) t1 ;; t2) t2 ;; t3) t3 ;; t4) t4 ;; t5) t5 ;;
  t6-ad) t6_ad ;; t6-ssh) t6_ssh ;; t6-http) t6_http ;; t6-r4) t6_r4 ;;
  tout) t1; t2; t3; t4; t5; pause 5; t6_ssh; t6_http; t6_r4; t6_ad ;;
  *) echo "Usage : $0 t1|t2|t3|t4|t5|t6-ad|t6-ssh|t6-http|t6-r4|tout"; exit 1 ;;
esac
echo
echo "T7 (persistance) : sur BIGDATA01, Ctrl+C sur le job Spark, le relancer (./run_job.sh),"
echo "puis relire les mêmes données dans Cassandra (requetes.cql) et Kibana."

#!/usr/bin/env bash
# The public site on one Azure machine. Run from a computer where `az login` is done.
#
#   deploy/azure.sh create    new machine, about 10 minutes until the site answers
#   deploy/azure.sh start     switch it on again
#   deploy/azure.sh stop      switch it off. Only the disk still costs money
#   deploy/azure.sh destroy   delete machine, disk and address. Nothing costs money
#   deploy/azure.sh status    is it on, does the site answer
#   deploy/azure.sh ssh ...   open a shell or run a command on it
set -euo pipefail
cd "$(dirname "$0")"
[ -f .env ] || { echo "Copy deploy/.env.example to deploy/.env and fill it in."; exit 1; }
source .env
GROUP=fraud-v2 VM=fraud-live KEY=$HOME/.ssh/fraud_v2
# The free Azure name works on its own. DuckDNS is for keeping one address across different accounts.
if [ "${USE_DUCKDNS:-no}" = yes ]; then SITE=$SITE_NAME.duckdns.org; else SITE=$SITE_NAME.$AZURE_REGION.cloudapp.azure.com; fi
vm() { az vm "$1" -g "$GROUP" -n "$VM" "${@:2}"; }

point_dns() {
  [ "${USE_DUCKDNS:-no}" = yes ] || return 0
  local ip; ip=$(vm show -d --query publicIps -o tsv)
  # The token goes in through stdin, so it never appears in the process list.
  local token; token=$(grep '^DUCKDNS_TOKEN=' "$SECRETS_FILE" | cut -d= -f2-)
  local reply; reply=$(printf 'url = "https://www.duckdns.org/update?domains=%s&token=%s&ip=%s"\n' "$SITE_NAME" "$token" "$ip" | curl -sS -K -)
  [ "$reply" = OK ] || { echo "DuckDNS refused the update"; exit 1; }
  echo "$SITE now points to the machine"
}

allow_me() { # SSH only from the address this script runs on
  local me; me=$(curl -sS https://checkip.amazonaws.com)
  az network nsg rule create -g "$GROUP" --nsg-name "$VM-nsg" -n ssh --priority 200 --access Allow --protocol Tcp \
    --destination-port-ranges 22 --source-address-prefixes "$me/32" -o none
}

wait_site() {
  local began=$SECONDS
  for _ in $(seq 120); do
    curl -sf -m 5 "https://$SITE/_stcore/health" >/dev/null && { echo "https://$SITE answers after $((SECONDS - began)) s"; return; }
    sleep 10
  done
  echo "The site did not answer within 20 minutes. Look at: deploy/azure.sh ssh journalctl -u fraud"; exit 1
}

case "${1:-}" in
  create)
    [ -f "$KEY" ] || ssh-keygen -q -t ed25519 -N '' -C fraud-v2 -f "$KEY"
    az group create -n "$GROUP" -l "$AZURE_REGION" -o none
    az network nsg create -g "$GROUP" -n "$VM-nsg" -o none
    az network nsg rule create -g "$GROUP" --nsg-name "$VM-nsg" -n https --priority 100 --access Allow --protocol Tcp \
      --destination-port-ranges 443 -o none
    allow_me
    init=$(mktemp); trap 'rm -f "$init"' EXIT
    sed -e "s#__SITE__#$SITE#; s#__REPO__#$REPO#; s#__VERSION__#$VERSION#g" cloud-init.yaml > "$init"
    vm create --image Ubuntu2404 --size "$AZURE_SIZE" --os-disk-size-gb 64 --storage-sku StandardSSD_LRS \
      --admin-username azureuser --ssh-key-values "$KEY.pub" --nsg "$VM-nsg" --public-ip-sku Standard --public-ip-address-dns-name "$SITE_NAME" \
      --custom-data "$init" -o none
    point_dns; wait_site ;;
  start)   vm start -o none; allow_me; point_dns; wait_site ;;
  stop)    vm deallocate -o none; echo "Off. The disk costs about \$5 a month; use destroy for long breaks." ;;
  destroy) az group delete -n "$GROUP" --yes -o none; echo "Deleted everything in $GROUP." ;;
  status)
    vm show -d --query '{state:powerState, size:hardwareProfile.vmSize, ip:publicIps}' -o table 2>/dev/null || { echo "No machine exists."; exit 0; }
    curl -sf -m 8 "https://$SITE/_stcore/health" >/dev/null && echo "https://$SITE is up" || echo "The site is not answering" ;;
  ssh) exec ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$HOME/.ssh/fraud_v2_hosts" \
         "azureuser@$(vm show -d --query publicIps -o tsv)" "${@:2}" ;;
  *) grep '^#  ' "$0"; exit 2 ;;
esac

#!/bin/bash
# Restart the ccc-bot systemd services: all four, or only the ones named.
#   services/restart.sh             # everything
#   services/restart.sh cccbot      # only the Discord bot
all=(cccbot cccbot-scraper cccbot-problem-scraper cccbot-web)
services=("$@")
[ $# -eq 0 ] && services=("${all[@]}")
for s in "${services[@]}"; do
    if [[ " ${all[*]} " != *" $s "* ]]; then
        echo "unknown service: $s (expected: ${all[*]})" >&2
        exit 1
    fi
done
sudo systemctl restart "${services[@]}"
systemctl status "${services[@]}" --no-pager

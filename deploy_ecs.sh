#!/bin/bash
set -x
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y python3 python3-venv python3-pip curl
mkdir -p /opt/sgm/data
cd /opt/sgm
curl -sL -H "Accept: application/vnd.github.raw" https://api.github.com/repos/arinhow/sgm-fc-pkg/contents/app_ecs.py -o /opt/sgm/app.py
python3 -m venv /opt/sgm/venv
/opt/sgm/venv/bin/pip install -q -i https://mirrors.aliyun.com/pypi/simple/ --upgrade pip setuptools wheel
/opt/sgm/venv/bin/pip install -q -i https://mirrors.aliyun.com/pypi/simple/ flask flask-cors requests musicdl pillow lxml pycryptodome
cat >/etc/systemd/system/sgm.service <<'UNIT'
[Unit]
Description=SoundTrack backend
After=network-online.target
[Service]
WorkingDirectory=/opt/sgm/data
Environment=PORT=5000
Environment=HOST=0.0.0.0
ExecStart=/opt/sgm/venv/bin/python /opt/sgm/app.py
Restart=always
RestartSec=3
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now sgm
sleep 12
systemctl is-active sgm
curl -s -m 20 http://127.0.0.1:5000/api/ping
echo
echo DEPLOY_DONE
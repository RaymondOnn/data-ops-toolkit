#!/bin/bash
set -e

mkdir -p /run/sshd

cp /run/secrets/ssh_key.pub /home/deploy/.ssh/authorized_keys
chown deploy:deploy /home/deploy/.ssh/authorized_keys
chmod 600 /home/deploy/.ssh/authorized_keys

exec /usr/sbin/sshd -D

#!/bin/bash
# Runs on the server at install: builds bot.js from crypto-bot.html (shared strategy code) + server-part.js
set -e
cd /opt/cryptobot
H=crypto-bot.html
ln(){ grep -n "$1" $H | head -1 | cut -d: -f1; }
a=$(ln '^const DEFAULTS = {'); b=$(( $(ln '^let S = Object.assign') - 1 ))
c=$(ln '^const TF_MS'); d=$(( $(ln '^function updateHeader') - 1 ))
e=$(ln '^/\* ---------- indicators'); f=$(( $(ln '^/\* ---------- backtest engine') - 1 ))
g=$(ln '^function describe'); h=$(( $(ln '^async function tick') - 1 ))
{ echo '#!/usr/bin/env node'; echo '"use strict";'; echo '/* Crypto paper-trading bot — server version. Strategy code is shared with crypto-bot.html. */'
  sed -n "${a},${b}p;${c},${d}p;${e},${f}p;${g},${h}p" $H; cat server-part.js; } > bot.tmp.js
node --check bot.tmp.js && mv bot.tmp.js bot.js && chmod 755 bot.js

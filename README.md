# Wobble Party — online server

This folder is the whole online game: `server.js` serves the game page (`public/`) and runs
Quick Match and Play with Friends rooms over WebSocket. It has **no dependencies**.

## Deploy on Railway (pick one)

**A. From GitHub (easiest to update later)**
1. Make a new GitHub repository and upload everything in this folder (server.js, package.json, README.md, public/).
2. On railway.app → **New Project → Deploy from GitHub repo** → pick the repository.
3. Railway sees `package.json` and runs `npm start` by itself.
4. Open the service → **Settings → Networking → Generate Domain**. That link is your game.

**B. With the Railway CLI**
1. Install it: `npm i -g @railway/cli`, then `railway login`.
2. In this folder: `railway init` (new project), then `railway up`.
3. In the Railway dashboard: **Settings → Networking → Generate Domain**.

## Check it works
- Open `https://<your-domain>/health` — it shows how many people are online.
- Open the game link on two devices → Play → ⚡ Quick Match. Both should land in the same match.

## Updating the game
Replace `public/index.html` (and `public/music/`) with the new build and redeploy
(push to GitHub, or run `railway up` again).

## CrazyGames
- The server downloads the 3D engine (three.js) into `public/vendor/` when it starts, so the game doesn't rely on an outside CDN.
- Download the ready-to-upload build from `https://<your-domain>/crazygames-build.zip` and upload that zip in the CrazyGames Developer Portal.
- The CrazyGames copy of the game connects to this Railway server for online play (`wss://wobbleparty.up.railway.app`).

## Run it on your own computer
`node server.js` then open http://localhost:8080 (needs Node 18 or newer).

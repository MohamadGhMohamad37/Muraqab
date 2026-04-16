<p align="center">
  <img src="./public/images/logo.png" width="160" alt="Logo" />
</p>

<p align="center">
  <img src="./public/images/width-logo.png" width="420" alt="Width Logo" />
</p>

<p align="center">
  <b>Developed by Mohamad Ghazi Mohamad</b>
</p>

## Remote Sync + Download Manager (Node.js)

### Requirements
- Node.js 18+
- `rsync` installed locally
- SSH access to VPS (SSH key preferred)
- Optional: `sshpass` if you insist on password fallback

### Setup
```bash
cd /home/bithunter37/serve/script
cp .env.example .env
```

Edit `.env`:
- **REMOTE_HOST**, **REMOTE_USER**
- **SSH_KEY_PATH** (preferred)
- **REMOTE_BASE** (default `/home`)
- **LOCAL_BASE** (where to store downloads)
- **PARALLELISM** (3–5 recommended)
- Optional: **API_KEY** to protect control endpoints when binding to `0.0.0.0`

On first run (`npm start`), if `.env` is missing/empty (or still has example values), the app will prompt you to enter:
- **SSH_KEY_PATH**
- **REMOTE_HOST**
- **REMOTE_PORT**
- **REMOTE_USER**
- **REMOTE_BASE**
- **LOCAL_BASE**

### Run
```bash
npm install
npm start
```

Open dashboard:
- `http://127.0.0.1:3000/` (port may auto-increment if in use)

### Optional: API key protection
- Set `API_KEY` in `.env` to require `x-api-key` for `/api/control/*` and Socket.IO.
- In the dashboard, click **Set API Key** once (stored in your browser localStorage).

### Notes
- Parallel mode: by default we do a lightweight SSH discovery `ls -1 $REMOTE_BASE` and sync top-level entries in parallel.
- To hard-set streams without discovery, set:
  - `REMOTE_PATHS=/home/user1,/home/user2,/home/user3`


Add containers that require connections from internet to this compose's network. Then configure them in Cloudflare Tunnel dashboard.

# Running

Make sure `.env` exists.

```
# cat .env
CF_TUNNEL_TOKEN=<token>
```

Then

```
# docker compose up -d
```
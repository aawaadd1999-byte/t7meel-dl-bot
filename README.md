# T7meel Downloader 📥 (@T7meel_dl_bot)

Public Telegram downloader bot. Separate process, separate repo, separate host
from the personal bot — nothing here touches that one.

Send a link, pick video or audio, get the file back.

## Free tier
- 10 downloads per user per day
- video up to 20 MB, audio up to 49 MB
- 20 s between requests per user, 2 concurrent jobs, 500 jobs/day global

## How it runs
- Webhook mode (`/tg/<WEBHOOK_SECRET>`), because the host sleeps when idle.
- A Cloudflare Worker cron pings `/ka` every 5 minutes to keep the service awake.
- YouTube goes through the Cloudflare Worker (which reaches the source from its
  own IP); other sites go through yt-dlp.
- Files over 1.5 MB are uploaded to Telegram through the Worker, because host
  egress to api.telegram.org is throttled.

## Env
| name | meaning |
| --- | --- |
| `BOT_TOKEN` | bot token from BotFather (required) |
| `WEBHOOK_SECRET` | random path segment for the webhook |
| `PUBLIC_URL` | public https URL; setWebhook is called on boot |
| `YT_WORKER` | Cloudflare Worker base URL |
| `FREE_MAX_MB` / `FREE_MAX_AUDIO_MB` | per-file caps (default 20 / 49) |
| `DAILY_PER_USER` / `GLOBAL_DAILY` | quotas (default 10 / 500) |
| `RATE_SECS` | seconds between requests per user (default 20) |
| `MAX_CONCURRENT` | parallel jobs (default 2) |

## Endpoints
- `GET /health` — liveness
- `GET /ka` — keep-alive counter (pinged by the Worker cron)
- `GET /stats?secret=…` — usage, queue depth

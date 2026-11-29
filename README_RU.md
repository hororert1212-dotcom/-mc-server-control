# MC Server Control v5 — test package

## Included
- Telegram bot with user profiles, admin profile lookup by Telegram ID or username, manual Pro grants/revokes, audit records.
- PostgreSQL additive schema (`CREATE TABLE IF NOT EXISTS`).
- Notification preferences and resource threshold alerts with cooldown.
- Subscription expiry worker.
- Admin diagnostics for PostgreSQL, Telegram API and agent heartbeat count.
- Owner-initiated support request with admin approval/denial and 30-minute permission record.
- Windows agent reports system CPU/RAM/disk, Java process presence and PID.

## Deployment safety
1. Do not delete or edit the existing v4 Render service or database.
2. Upload this package to a new GitHub branch `mc-server-control-v5`.
3. Create a separate Render service for v5.
4. Configure environment variables listed in `.env.example`.
5. If v4 and v5 use the same Telegram bot token, they will compete for the webhook. Use a separate test bot token for staging, or switch the webhook only during a planned migration.
6. Test against a copy/staging database first. Configure backups before production.

## Honest limitations
- The agent does NOT report real player count or TPS; these fields remain unavailable (`players=0`, `tps=null`).
- Remote command execution and interactive console are disabled.
- Support approval records a time-limited permission and notifies the owner, but this package does not yet stream console/logs to the admin.
- Payment processing with Telegram Stars is disabled. Pro is issued manually by `/grant`.
- This is a test build, not a production-ready commercial release. Review and test before production use.

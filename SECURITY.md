# Security

This router sits between an upstream client and a model server, and it holds keys.

## Reporting an issue
Open a **private** security report (GitHub private vulnerability reporting) or email the maintainer.
Do not file a public issue for anything that exposes a key, token, or bypass.

## Design rules this project follows
- Secrets are read from **environment variables only**. `config.yaml` stores the *names* of the
  variables, never values, and is safe to commit by design.
- Two trust tiers: a **service key** (client-facing inference) and an **admin key** (panel/state).
  Client-supplied `Authorization` headers are **never forwarded** to the upstream model server.
- An unauthenticated request to any protected route gets `401`; a cold model gets `503 + Retry-After`
  rather than a blocking wait.
- User keys are stored `0640 root:<group>` and are revocable without a restart.

## If you deploy this
- Bind to `127.0.0.1` unless you have a reason not to, and firewall the port to specific hosts.
- Rotate keys if they ever appear in a shell transcript, log, or screenshot.
- Run `tests/keys-test.sh` (34 assertions) after any auth change — it covers both tiers, Basic and
  Bearer, revocation, and the forwarding rules above.

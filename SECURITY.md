# Security policy

## Reporting a vulnerability

Please report security problems privately, not in a public issue.

Use GitHub's private reporting: open the repository's **Security** tab and choose
**Report a vulnerability**. Include what you found, the rudis version or commit, and how to
reproduce it.

You should get a reply within a week. Once a fix is ready, it ships in a release with a GitHub
security advisory that credits you, unless you'd rather not be named.

## Supported versions

rudis is pre-1.0. Only the latest release gets security fixes. Upgrade before reporting if you
can, and say so if the problem is only in an older release.

## Deploying safely

rudis follows Redis's security model: anyone who can connect and authenticate can run any
command they're allowed to, including `EVAL`. If a server is reachable from an untrusted network:

- Set a password (`requirepass`) or ACL users, and keep `protected-mode yes` (the default
  outside Docker).
- Bind to private interfaces (`--bind`), or put rudis behind a firewall.
- Deny command categories a client doesn't need, for example `-@scripting` or `-@dangerous`.
- Use TLS (`--tls-port`) across networks you don't control.
- Keep the Prometheus endpoint (`--metrics-port`) on its default `127.0.0.1` bind: it has no
  authentication.

The official Docker image turns protected mode off and sets no password, as the official Redis
image does, and serves metrics on port 9121 inside the container. Don't publish port 6379 beyond
a trusted network without setting `requirepass` (in a config file, or `CONFIG SET requirepass`),
and don't publish 9121 at all unless your metrics network is trusted.

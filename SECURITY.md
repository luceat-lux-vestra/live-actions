## Environment Variables for Production

### Required Environment Variables

```bash
# Security Configuration
WEBHOOK_SECRET=your-github-webhook-secret
ENVIRONMENT=production
TLS_ENABLED=true

# Server Configuration
PORT=8080
# When the reverse proxy is on the same host, restrict the backend to loopback:
BIND_ADDRESS=127.0.0.1
LOG_LEVEL=info

# Data Management Configuration
DATA_RETENTION_DAYS=30
CLEANUP_INTERVAL_HOURS=24
```

## Production Deployment Requirements

### 1. **HTTPS/TLS Configuration**
```bash
# Set environment variables
export ENVIRONMENT=production
export TLS_ENABLED=true
```

**Important**: The application does not implement TLS directly. The `TLS_ENABLED` flag controls secure cookie settings and security headers. For production deployments, use a reverse proxy (nginx, Traefik, CloudFlare) or load balancer for TLS termination.

### 2. **Database Security**
- SQLite database file is stored locally with restricted directory permissions (`0700`)
- Database path is configurable via `DATABASE_PATH` (default: `./data/live-actions.db`)

### 3. **Network Security**
- Deploy behind a WAF (Web Application Firewall)
- Use private networks for database connections
- Implement network-level rate limiting

### Dashboard access boundary

CSRF, Referer and Origin checks are not authentication or repository authorization.
The dashboard (including External Dashboard, review activity, REST APIs, SSE,
metrics and static UI) must be treated as a trusted-operator interface.
Do not expose it publicly when collecting nonpublic repository metadata.
At the reverse proxy, allow unauthenticated access only to the exact signed
`POST /webhook` route; require authenticated operator access to all other
paths and methods, deny by default, and prevent direct access to the backend.
For a same-host reverse proxy, explicitly set `BIND_ADDRESS=127.0.0.1`
(or `::1` with the proxy configured for IPv6 loopback), and verify the actual
bound listener. An unset `BIND_ADDRESS` retains wildcard listening for
existing deployments and requires an independent network access restriction.
The binding setting is not authentication: the trusted proxy and local host
remain part of the access boundary. For separate-container or separate-host
proxies, establish the equivalent independent network isolation rather than
assuming loopback binding works across hosts.
Webhook HMAC validation must remain enabled. Verify the routing policy with
unauthenticated API, SSE and UI requests before enabling private repositories.
The application does not implement per-repository viewer authorization.
A shared dashboard is appropriate only for operators authorized to see all
collected repositories.

### 4. **Application Security Features**
- **CSRF Protection**: All API endpoints include CSRF token validation
- **Origin Validation**: Dashboard API endpoints validate referer headers
- **Security Headers**: Comprehensive security headers applied automatically
- **Input Validation**: All user inputs are validated and sanitized
- **Request Logging**: Security-relevant events are logged with structured logging
- **Webhook Signature Validation**: GitHub webhook signatures are verified using HMAC-SHA256

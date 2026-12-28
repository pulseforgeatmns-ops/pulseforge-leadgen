# 004W Render private gateway transport

**Status:** isolated repository transport compatibility. Neither the gateway
nor issuer is deployed or mounted. Production activation remains **NO-GO**.

The current Render private-network reference gives a private service an
internal DNS address such as `gateway-ne5j:10000` and requires listening on a
reachable interface. 004W permits that exact, operator-configured single-label
hostname in `createGatewayClient` and permits `0.0.0.0` in `run.js` only when
`RENDER_SERVICE_TYPE=pserv` and `LW_GATEWAY_PRIVATE_SERVICE=true`. A private
network address, DNS name, or bind interface does not authorize a request.

## Configuration contract

| Workload | Required configuration before an independently approved activation |
| --- | --- |
| Application-side gateway client | `enabled=true`, exact HTTPS URL `https://<render-internal-host>:<port>/v1/governed-draft-operation`, matching `expectedGatewayHost`, bounded `timeoutMs` (1–10000), client key/certificate, CA; optional `servername` must equal the Render host. No browser value selects these. |
| Gateway private-service process | `LW_GATEWAY_ENABLED=true`, `LW_GATEWAY_PRIVATE_SERVICE=true`, Render-injected `RENDER_SERVICE_TYPE=pserv`, explicit `LW_GATEWAY_BIND_HOST=0.0.0.0`, valid nonzero `LW_GATEWAY_BIND_PORT`, and an independently provisioned `LW_GATEWAY_BOOTSTRAP_MODULE`. No production module is provided by this milestone. |
| Gateway bootstrap | Server TLS key/certificate/CA, pinned authorized client certificate fingerprints, dedicated `lw_gateway_runtime` pool with connection timeout, and trusted session authority. Missing components refuse startup. |

The client requires canonical URL parsing, a documented Render-style internal
hostname ending in a four-character service suffix, exact hostname match,
explicit port and path, HTTPS, no user information, query or fragment, and
full certificate validation. It does not follow redirects. It rejects IP
destinations by default. Loopback is available only through an explicit
isolated-test flag outside `NODE_ENV=production`; a synthetic DNS lookup is
likewise rejected in production. Private RFC1918 IPs remain rejected. No
plaintext or unrestricted direct database fallback exists.

Render's injected `RENDER_SERVICE_TYPE` is `pserv` for private services and
`web` for public web services. The explicit flag is an additional operator
control, not proof of network isolation. Before deployment, independently
verify that the Render resource is a private service in the correct workspace,
region and project environment, has no public URL, and uses the intended
internal DNS name. Keep the service's own server certificate valid for that
name. The caller must verify its CA and DNS identity; the server must verify
and pin the client certificate. Rotate certificates and fingerprints through
separate custody procedures; an expired or revoked certificate must fail
closed. Health checks return no protected data and require mTLS. Process
shutdown closes the HTTPS listener and its dedicated pool.

## Isolated verification and authority boundary

`test/livingWorkspaceRenderTransport004w.test.js` uses synthetic certificates
and a local DNS lookup to simulate Render's internal name over a real HTTPS
socket. It verifies a valid pinned caller reaches the constrained gateway
transaction; another caller, untrusted server CA, wrong server identity, and
expired client certificate fail. It also checks redirects are not followed,
timeouts and oversized bodies refuse, startup guards reject a public-service
bind, and the gateway pool closes on shutdown. The 004R–004U PostgreSQL tests
remain the evidence for Ed25519, nonce transaction, session/revision binding,
role grants, immutable history, and content-review-only receipts.

004W changes no database migration, signing format, issuer, challenge,
operational command, AMO execution approval, outbound pathway, or existing P0
gate. Production still needs an independent issuer and key custody, private
gateway provisioning, certificates and mTLS identity lifecycle, actual
database-role separation, migration authorization, backup/restore and full
release verification, policy resolution, and P0 clearance.

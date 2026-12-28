# HTTP gateway

## Send a point over HTTP

Run a node and keep the gateway alive during these requests. For the Python example, issue requests inside the context manager from another terminal using the printed gateway address. Replace port 8086 below if your operating system assigned a different port.

The sample uses a separate `market.quotes` table with a string key `symbol`, a microsecond timestamp `time` and a floating-point `price`. Create it using the [table guide](guide-python.md#4-tables) with those three fields. The gateway's namespace is `market`.

```bash
curl -i http://127.0.0.1:8086/ping
curl -i -X POST 'http://127.0.0.1:8086/api/v2/write?precision=us' \
  --data-binary 'quotes,symbol=AAPL price=190.5 1000000'
curl http://127.0.0.1:8086/metrics
```

The point is one second after the Unix epoch. Use `ns`, `us`, `ms` or `s` to match the sender. A qualified measurement such as `market.quotes` overrides the gateway namespace.

| Request | Expected response |
| --- | --- |
| `GET /ping` or `GET /health` | A liveness check for the gateway process |
| `POST /write` or `POST /api/v2/write` | HTTP 204 once a node receives the points. See [durability](how-it-works.md#11-from-memory-to-iceberg) for publication timing. |
| `GET /metrics` | Prometheus metrics for tables and nodes |

Beyond loopback the gateway requires a token. Send `Authorization: Token <token>` on writes and metrics requests. For a 401 check that header. For an ambiguous response, retry the same points with the original timestamps. See the [gateway tests](../crates/ticklake-gateway/tests/gateway.rs) for examples of authentication, retries and compression.

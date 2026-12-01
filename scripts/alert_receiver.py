"""Local stand-in for Slack / PagerDuty: accepts alert webhooks from the pipeline and Grafana,
prints them (docker compose logs alert-receiver) and lists them as JSON at GET /."""

import json
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RECEIVED: list[dict] = []


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)) or 0)
        try:
            payload = json.loads(body or b"{}")
        except json.JSONDecodeError:
            payload = {"raw": body.decode(errors="replace")}
        # Grafana sends a batch with alerts[]; the pipeline sends one alert with a title
        titles = [a.get("labels", {}).get("alertname") for a in payload.get("alerts", [])] or [payload.get("title")]
        status = payload.get("status", "firing")
        RECEIVED.append(
            {
                "path": self.path,
                "titles": titles,
                "status": status,
                "at": datetime.now(UTC).isoformat(),
                "payload": payload,
            }
        )
        print(f"[alert-receiver] {self.path} {status}: {titles}", flush=True)
        self.send_response(200)
        self.end_headers()

    def do_GET(self):  # noqa: N802
        data = json.dumps([{k: v for k, v in r.items() if k != "payload"} for r in RECEIVED]).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print("[alert-receiver] listening on :9099", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 9099), Handler).serve_forever()

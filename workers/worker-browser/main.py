import html.parser
import json
import os
import sys
import httpx


class TextExtractor(html.parser.HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._skip = False
        self._parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in ("script", "style", "noscript", "svg"):
            self._skip = True

    def handle_endtag(self, tag: str) -> None:
        if tag in ("script", "style", "noscript", "svg"):
            self._skip = False

    def handle_data(self, data: str) -> None:
        if not self._skip:
            txt = " ".join(data.split())
            if txt:
                self._parts.append(txt)

    def text(self, max_chars: int = 1500) -> str:
        joined = " ".join(self._parts)
        return joined[:max_chars]


def fetch_excerpt(client: httpx.Client, url: str) -> str:
    try:
        resp = client.get(url, timeout=8.0, follow_redirects=True)
        resp.raise_for_status()
        ctype = resp.headers.get("content-type", "")
        if "text/html" not in ctype and "text/plain" not in ctype:
            return ""
        parser = TextExtractor()
        parser.feed(resp.text[:100_000])
        return parser.text(1200)
    except Exception:
        return ""


def main() -> None:
    raw = sys.stdin.read()
    job = json.loads(raw)
    trace_id = job.get("trace_id", "")
    query = (job.get("query") or job.get("url") or "").strip()
    max_results = min(int(job.get("limit", 4)), 8)

    if not query:
        print(json.dumps({"status": "error", "error": "query is required"}))
        sys.exit(1)

    searxng_url = os.getenv("SEARXNG_URL", "http://127.0.0.1:8888").rstrip("/")
    results_out = []

    with httpx.Client(headers={"User-Agent": "EcosystemWorkerBrowser/1.0"}) as client:
        if query.startswith("http://") or query.startswith("https://"):
            excerpt = fetch_excerpt(client, query)
            results_out.append({"title": query, "url": query, "snippet": excerpt})
        else:
            resp = client.get(
                f"{searxng_url}/search",
                params={"q": query, "format": "json"},
                timeout=15.0,
            )
            resp.raise_for_status()
            items = resp.json().get("results", [])[:max_results]
            for idx, item in enumerate(items):
                url = item.get("url", "")
                snippet = item.get("content", "")
                excerpt = fetch_excerpt(client, url) if (idx < 2 and url) else ""
                results_out.append({
                    "title": item.get("title", ""),
                    "url": url,
                    "snippet": snippet,
                    "excerpt": excerpt,
                })

    print(json.dumps({
        "status": "done",
        "worker": "worker-browser",
        "trace_id": trace_id,
        "query": query,
        "results": results_out,
    }))


if __name__ == "__main__":
    main()

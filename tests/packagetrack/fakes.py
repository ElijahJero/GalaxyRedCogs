import json


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status = status
        self.body = body
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def read(self):
        if self.body is None:
            return b""
        return json.dumps(self.body).encode()


class FakeSession:
    """Records requests and replays queued responses per URL suffix."""

    def __init__(self):
        self.routes = {}
        self.calls = []

    def add(self, fragment, body=None, status=200, headers=None):
        self.routes.setdefault(fragment, []).append(FakeResponse(status, body, headers))

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        for fragment, queue in self.routes.items():
            if fragment in url:
                return queue.pop(0) if len(queue) > 1 else queue[0]
        raise AssertionError(f"Unexpected request {method} {url}")

    def urls(self):
        return [url for _, url, _ in self.calls]

    def count(self, fragment):
        return sum(fragment in url for url in self.urls())


def token_getter(services):
    async def get(name):
        return dict(services.get(name, {}))

    return get


OAUTH = {"client_id": "id", "client_secret": "secret"}
TOKEN = {"access_token": "tok", "expires_in": "3600"}

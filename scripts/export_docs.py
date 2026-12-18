"""Export Swagger from the private Docker network without embedding credentials."""

import sys
from http.client import HTTPConnection

from payments_service.bootstrap.settings import ApiSettings

settings = ApiSettings()
if not settings.local_docs:
    raise SystemExit("Documentation is only available locally")
http = HTTPConnection("127.0.0.1", settings.app_port, timeout=5)
try:
    http.request("GET", "/docs", headers={"X-API-Key": settings.api_key.get_secret_value()})
    response = http.getresponse()
    if response.status != 200:
        raise SystemExit(f"Swagger returned HTTP {response.status}")
    sys.stdout.buffer.write(response.read())
finally:
    http.close()

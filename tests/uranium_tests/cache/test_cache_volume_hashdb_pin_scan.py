#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

from collections import Counter
from collections.abc import Iterator
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
import threading
import time

import pytest

from tools.uranium.services import ATS, ATSFactory

VOLUME_SIZE = 128 * 1024 * 1024
FILL_SIZE = 1024 * 1024
FILL_INTERVAL = 0.01  # In seconds. The database only keeps what is pinned if the disk has the time to read it again.
SIZES = {"pinned": 100_000, "other": 100_000, "fill": FILL_SIZE}
NAMES = [str(n) for n in range(20)]
PINNED = [f"/pinned/{name}" for name in NAMES]
OTHERS = [f"/other/{name}" for name in NAMES]


def body_of(path: str) -> bytes:
    """Return the only right body for a path, whose size is that of its kind.

    :param path: Path of the object, which starts with one of ``SIZES``.
    """

    line = f"{path}\n".encode()
    size = SIZES[path.split("/")[1]]
    return (line * (size // len(line) + 1))[:size]


class Origin(ThreadingHTTPServer):
    """Serves an object for each path and counts what it was asked for."""

    daemon_threads = True

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), OriginHandler)
        self.requests: Counter[str] = Counter()


class OriginHandler(BaseHTTPRequestHandler):
    """Answers with an object that stays fresh for the whole test."""

    protocol_version = "HTTP/1.1"
    server: Origin

    def do_GET(self) -> None:
        """Send the body for the path."""

        self.server.requests[self.path] += 1
        body = body_of(self.path)
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Cache-Control", "max-age=36000")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        """Keep the output of the test short.

        :param format: Unused.
        :param args: Unused.
        """


@pytest.fixture
def origin() -> Iterator[Origin]:
    """Run an origin for one test."""

    with Origin() as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        yield server
        server.shutdown()
        thread.join()


def create_ats(factory: ATSFactory, name: str, database: Path, origin: Origin) -> ATS:
    """Configure Traffic Server with a database as its only volume, and no RAM cache.

    :param factory: Factory for isolated Traffic Server instances.
    :param name: Name of the instance.
    :param database: File for the database, which another instance may have used.
    :param origin: Origin behind it.
    """

    ats = factory.create(name)
    ats.storage_config.add_lines(
        [
            "cache:",
            "  volumes:",
            "    - id: 1",
            f"      size: {VOLUME_SIZE}",
            "      engine: hashdb",
            f"      path: {database}",
            "      ram_cache: false",
        ]
    )
    ats.records.update({"proxy.config.http.wait_for_cache": 1, "proxy.config.cache.permit.pinning": 1})
    ats.cache_config.add_line("url_regex=/pinned/ pin-in-cache=10h")
    ats.plugin_config.add_line("cache_scan.so")
    ats.remap_config.add_line(f"map / http://127.0.0.1:{origin.server_port}/")
    return ats


def fetch(ats: ATS, path: str) -> bytes:
    """Return the body of a response, which has to be a 200.

    :param ats: Traffic Server instance to ask.
    :param path: Path of the request.
    """

    connection = HTTPConnection("127.0.0.1", ats.http_port, timeout=30)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        assert response.status == 200, path
        return response.read()
    finally:
        connection.close()


def fetch_objects(ats: ATS, paths: list[str]) -> None:
    """Fetch objects and check their bodies.

    :param ats: Traffic Server instance to ask.
    :param paths: Paths of the objects.
    """

    for path in paths:
        assert fetch(ats, path) == body_of(path), path


def fill(ats: ATS, tag: str, volumes: float) -> None:
    """Write new objects, so that older ones are lost.

    :param ats: Traffic Server instance to ask.
    :param tag: Tells these objects from those of other calls.
    :param volumes: How much to write, as a multiple of the size of the volume.
    """

    for n in range(int(volumes * VOLUME_SIZE / FILL_SIZE)):
        fetch_objects(ats, [f"/fill/{tag}/{n}"])
        time.sleep(FILL_INTERVAL)


def scan(ats: ATS) -> Counter[str]:
    """Return how often a scan of the cache came to each path.

    :param ats: Traffic Server instance to ask.
    """

    page = fetch(ats, "/show-cache").decode()
    urls = re.findall(r"^URL: https?://[^/]+(/\S*)$", page, re.MULTILINE)
    assert f"{len(urls)} total objects in cache" in page
    return Counter(urls)


def check_pinned(ats: ATS, origin: Origin) -> None:
    """Check that what is pinned is the only thing that is left of the first objects.

    :param ats: Traffic Server instance to ask.
    :param origin: Origin behind it.
    """

    found = scan(ats)
    assert {path: found[path] for path in PINNED} == dict.fromkeys(PINNED, 1)
    assert not [path for path in OTHERS if path in found]
    assert set(found.values()) == {1}
    assert any(path.startswith("/fill/") for path in found)
    fetch_objects(ats, PINNED)
    assert {path: origin.requests[path] for path in PINNED} == dict.fromkeys(PINNED, 1)


def test_cache_volume_hashdb_pin_scan(ats_factory: ATSFactory, origin: Origin) -> None:
    """Pinned objects stay in a database, also after a restart, and a scan finds each object once.

    :param ats_factory: Factory for isolated Traffic Server instances.
    :param origin: Origin that counts requests.
    """

    if not ats_factory.has_feature("TS_USE_HASHDB"):
        pytest.skip("ATS was built without hashdb")
    directory = ats_factory.run_directory / "database"
    directory.mkdir()
    directory.chmod(0o777)
    first, second = (create_ats(ats_factory, name, directory / "hashdb.db", origin) for name in ("ts1", "ts2"))
    if not first.plugin_exists("cache_scan"):
        pytest.skip("ATS was built without the example plugins")

    first.start()
    fetch_objects(first, PINNED + OTHERS)
    assert scan(first) == Counter(PINNED + OTHERS)
    fill(first, "first", 2.5)
    check_pinned(first, origin)
    first.drain_and_stop()

    second.start()
    check_pinned(second, origin)
    fill(second, "second", 1.5)
    check_pinned(second, origin)
    fetch_objects(second, OTHERS)
    assert {path: origin.requests[path] for path in OTHERS} == dict.fromkeys(OTHERS, 2)

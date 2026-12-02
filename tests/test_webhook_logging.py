"""Regression coverage for credentials in Bitrix HTTP logs."""

import asyncio
import logging
import sys
from pathlib import Path

import httpx
import pytest

from adapters.bitrix_client import BitrixClient, RateLimiter


@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
def test_webhook_logging(
    level: int,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Capture masked URLs at the emitter and in stream and file output."""
    secret = "synthetic-hook_token"
    base = f"https://logging.example/rest/42/{secret}"
    method = "timeman.settings"
    masked_url = f"https://logging.example/rest/42/***/{method}.json"
    root = logging.getLogger()

    def respond(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == f"{base}/{method}.json"
        logging.getLogger("httpcore.http11").debug("target=%r", request.url.raw_path)
        root.info("Portal request: %s", request.url)
        return httpx.Response(200, json={"result": {}})

    async def call() -> None:
        async with BitrixClient(
            base, transport=httpx.MockTransport(respond), limiter=RateLimiter()
        ) as client:
            assert await client.call(method, {}) == {"result": {}}

    log_path = tmp_path / "radar.log"
    with log_path.open("w", encoding="utf-8") as log_file:
        handlers = (
            logging.StreamHandler(sys.stdout),
            logging.StreamHandler(sys.stderr),
            logging.StreamHandler(log_file),
        )
        for handler in handlers:
            root.addHandler(handler)
        try:
            with caplog.at_level(level), caplog.at_level(level, logger="httpx"):
                asyncio.run(call())
        finally:
            for handler in handlers:
                root.removeHandler(handler)
                handler.close()

    httpx_records = [record for record in caplog.records if record.name == "httpx"]
    assert len(httpx_records) == 1
    assert masked_url in httpx_records[0].getMessage()
    assert secret not in repr(httpx_records[0].__dict__)
    assert f"Portal request: {masked_url}" in caplog.text
    if level == logging.DEBUG:
        assert f"target=b'/rest/42/***/{method}.json'" in caplog.text
    captured = capsys.readouterr()
    for output in (
        caplog.text, captured.out, captured.err, log_path.read_text(encoding="utf-8")
    ):
        assert masked_url in output
        assert secret not in output

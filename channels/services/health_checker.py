import asyncio
from dataclasses import dataclass

import httpx

_FALLBACK_GET_STATUSES = {400, 403, 405, 501}
_DEFAULT_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (compatible; LiveTV-HealthCheck/1.0)',
}


@dataclass(frozen=True)
class StreamHealthResult:
    """Outcome of probing a single stream URL."""

    url: str
    is_online: bool
    status_code: int | None = None
    error: str = ''


def _looks_like_html_error(content_type: str, sample: bytes) -> bool:
    ct = content_type.lower()
    if 'text/html' not in ct:
        return False
    prefix = sample.lstrip().lower()
    return prefix.startswith(b'<!doctype') or prefix.startswith(b'<html')


async def check_single_stream(
    client: httpx.AsyncClient,
    url: str,
    extra_headers: dict[str, str] | None = None,
) -> StreamHealthResult:
    """Check if a stream URL responds with a valid non-HTML 2xx/3xx response."""
    headers = dict(_DEFAULT_HEADERS)
    if extra_headers:
        headers.update(extra_headers)

    try:
        head_resp = await client.head(url, headers=headers)
        if 200 <= head_resp.status_code < 400:
            ct = head_resp.headers.get('content-type', '')
            if 'text/html' not in ct.lower():
                return StreamHealthResult(
                    url=url,
                    is_online=True,
                    status_code=head_resp.status_code,
                )

        if head_resp.status_code not in _FALLBACK_GET_STATUSES and not (
            200 <= head_resp.status_code < 400
        ):
            return StreamHealthResult(
                url=url,
                is_online=False,
                status_code=head_resp.status_code,
            )

        async with client.stream('GET', url, headers=headers) as get_resp:
            status_code = get_resp.status_code
            if not (200 <= status_code < 400):
                return StreamHealthResult(
                    url=url,
                    is_online=False,
                    status_code=status_code,
                )
            ct = get_resp.headers.get('content-type', '')
            sample = b''
            async for chunk in get_resp.aiter_bytes():
                sample += chunk
                if len(sample) >= 512:
                    break
            is_html_page = _looks_like_html_error(ct, sample[:512])
            return StreamHealthResult(
                url=url,
                is_online=not is_html_page,
                status_code=status_code,
                error='Unexpected HTML response' if is_html_page else '',
            )
    except httpx.HTTPError as exc:
        return StreamHealthResult(url=url, is_online=False, error=str(exc))


async def check_streams_batch(
    targets: list[tuple[str, dict[str, str]]],
    *,
    concurrency: int = 25,
    timeout: float = 4.0,
) -> dict[str, StreamHealthResult]:
    """Probe multiple stream URLs concurrently without downloading video bodies."""
    if not targets:
        return {}

    safe_concurrency = max(1, concurrency)
    semaphore = asyncio.Semaphore(safe_concurrency)
    limits = httpx.Limits(
        max_connections=safe_concurrency,
        max_keepalive_connections=min(safe_concurrency, 20),
    )

    async def _bounded_check(
        client: httpx.AsyncClient, url: str, hdrs: dict[str, str]
    ) -> StreamHealthResult:
        async with semaphore:
            return await check_single_stream(client, url, hdrs)

    async with httpx.AsyncClient(
        follow_redirects=True,
        timeout=httpx.Timeout(timeout),
        limits=limits,
    ) as client:
        tasks = [_bounded_check(client, url, hdrs) for url, hdrs in targets]
        results = await asyncio.gather(*tasks)

    return {res.url: res for res in results}

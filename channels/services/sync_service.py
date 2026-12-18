import asyncio
from dataclasses import dataclass

from django.db import transaction
from django.utils import timezone
from django.utils.text import slugify
import httpx

from channels.models import Category, Channel, PlaylistSource
from channels.services.defaults import DEFAULT_PLAYLIST_SOURCES
from channels.services.health_checker import StreamHealthResult, check_streams_batch
from channels.services.m3u_parser import ParsedChannel, parse_m3u

_DISPLAY_ORDER_MAP = {
    item['default_category_name'].lower(): item['display_order']
    for item in DEFAULT_PLAYLIST_SOURCES
}


@dataclass
class SyncSummary:
    """Aggregate statistics returned by sync operations."""

    sources_processed: int = 0
    parsed_channels: int = 0
    created_channels: int = 0
    updated_channels: int = 0
    online_channels: int = 0
    offline_channels: int = 0
    failed_sources: int = 0


def _make_unique_category_slug(name: str) -> str:
    base = slugify(name) or 'general'
    return base[:100]


def _get_or_create_categories(names: set[str]) -> dict[str, Category]:
    existing_by_slug = {cat.slug: cat for cat in Category.objects.all()}
    result: dict[str, Category] = {}

    for name in sorted(names):
        clean_name = (name or 'General').strip()[:100]
        slug = _make_unique_category_slug(clean_name)
        if slug in existing_by_slug:
            result[clean_name] = existing_by_slug[slug]
            continue
        order = _DISPLAY_ORDER_MAP.get(clean_name.lower(), 100)
        cat, _ = Category.objects.get_or_create(
            slug=slug,
            defaults={'name': clean_name, 'display_order': order},
        )
        existing_by_slug[slug] = cat
        result[clean_name] = cat

    return result


def fetch_m3u_text(url: str, *, timeout: float = 15.0) -> str:
    """Fetch raw M3U playlist text from an HTTP(S) URL."""
    with httpx.Client(follow_redirects=True, timeout=timeout) as client:
        response = client.get(url)
        response.raise_for_status()
        return response.text


def upsert_parsed_channels(
    parsed_channels: list[ParsedChannel],
    *,
    source: PlaylistSource | None = None,
    health_results: dict[str, StreamHealthResult] | None = None,
    skip_health_check: bool = False,
) -> tuple[int, int, int, int]:
    """Upsert parsed channels and return (created, updated, online, offline)."""
    if not parsed_channels:
        return 0, 0, 0, 0

    now = timezone.now()
    category_names = {ch.category_name for ch in parsed_channels}
    categories = _get_or_create_categories(category_names)

    urls = [ch.stream_url for ch in parsed_channels]
    existing_map = {
        obj.stream_url: obj for obj in Channel.objects.filter(stream_url__in=urls)
    }

    to_create: list[Channel] = []
    to_update: list[Channel] = []
    online_count = 0
    offline_count = 0

    for item in parsed_channels:
        category = categories.get(item.category_name)
        health = health_results.get(item.stream_url) if health_results else None

        if skip_health_check or health is None:
            is_online = True
            status_code = None
            checked_at = None
        else:
            is_online = health.is_online
            status_code = health.status_code
            checked_at = now

        if is_online:
            online_count += 1
        else:
            offline_count += 1

        existing = existing_map.get(item.stream_url)
        if existing is None:
            to_create.append(
                Channel(
                    name=item.name,
                    tvg_id=item.tvg_id,
                    stream_url=item.stream_url,
                    logo_url=item.logo_url,
                    category=category,
                    source=source,
                    country=item.country,
                    language=item.language,
                    http_headers=item.http_headers,
                    is_online=is_online,
                    last_checked=checked_at,
                    last_status_code=status_code,
                )
            )
        else:
            existing.name = item.name
            existing.tvg_id = item.tvg_id
            existing.logo_url = item.logo_url
            existing.category = category
            if source is not None:
                existing.source = source
            existing.country = item.country
            existing.language = item.language
            existing.http_headers = item.http_headers
            if not skip_health_check and health is not None:
                existing.is_online = is_online
                existing.last_checked = checked_at
                existing.last_status_code = status_code
                if is_online:
                    existing.report_count = 0
            to_update.append(existing)

    with transaction.atomic():
        if to_create:
            Channel.objects.bulk_create(to_create, ignore_conflicts=True)
        if to_update:
            Channel.objects.bulk_update(
                to_update,
                [
                    'name',
                    'tvg_id',
                    'logo_url',
                    'category',
                    'source',
                    'country',
                    'language',
                    'http_headers',
                    'is_online',
                    'last_checked',
                    'last_status_code',
                    'report_count',
                    'updated_at',
                ],
            )

    return len(to_create), len(to_update), online_count, offline_count


def sync_playlist_url(
    url: str,
    *,
    source: PlaylistSource | None = None,
    fallback_category: str = 'General',
    skip_health_check: bool = False,
    concurrency: int = 25,
    timeout: float = 4.0,
    limit: int | None = None,
) -> SyncSummary:
    """Download, parse, optionally health-check, and upsert a single M3U URL."""
    summary = SyncSummary(sources_processed=1)
    content = fetch_m3u_text(url)
    parsed = parse_m3u(content, fallback_category=fallback_category)
    if limit is not None and limit > 0:
        parsed = parsed[:limit]

    summary.parsed_channels = len(parsed)

    health_results: dict[str, StreamHealthResult] | None = None
    if not skip_health_check and parsed:
        targets = [(ch.stream_url, ch.http_headers) for ch in parsed]
        health_results = asyncio.run(
            check_streams_batch(targets, concurrency=concurrency, timeout=timeout)
        )

    created, updated, online, offline = upsert_parsed_channels(
        parsed,
        source=source,
        health_results=health_results,
        skip_health_check=skip_health_check,
    )
    summary.created_channels = created
    summary.updated_channels = updated
    summary.online_channels = online
    summary.offline_channels = offline
    return summary


def recheck_existing_channels(
    *,
    concurrency: int = 25,
    timeout: float = 4.0,
    limit: int | None = None,
) -> SyncSummary:
    """Re-verify existing channels stored in the database."""
    qs = Channel.objects.all().order_by('id')
    if limit is not None and limit > 0:
        qs = qs[:limit]
    channels = list(qs)
    summary = SyncSummary(parsed_channels=len(channels))
    if not channels:
        return summary

    targets = [(ch.stream_url, ch.http_headers or {}) for ch in channels]
    health_results = asyncio.run(
        check_streams_batch(targets, concurrency=concurrency, timeout=timeout)
    )

    now = timezone.now()
    for ch in channels:
        result = health_results.get(ch.stream_url)
        if result is None:
            continue
        ch.is_online = result.is_online
        ch.last_checked = now
        ch.last_status_code = result.status_code
        if result.is_online:
            ch.report_count = 0
            summary.online_channels += 1
        else:
            summary.offline_channels += 1

    with transaction.atomic():
        Channel.objects.bulk_update(
            channels,
            ['is_online', 'last_checked', 'last_status_code', 'report_count', 'updated_at'],
        )
    summary.updated_channels = len(channels)
    return summary

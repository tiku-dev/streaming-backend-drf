from dataclasses import dataclass, field
import re
from urllib.parse import urlparse

_ATTR_PATTERN = re.compile(r'([a-zA-Z0-9_-]+)\s*=\s*"([^"]*)"')
_TVG_ID_COUNTRY_PATTERN = re.compile(r'\.([a-zA-Z]{2})(?:@|$)')


@dataclass(frozen=True)
class ParsedChannel:
    """Normalized channel entry extracted from an M3U playlist."""

    name: str
    stream_url: str
    tvg_id: str = ''
    logo_url: str = ''
    category_name: str = 'General'
    country: str = ''
    language: str = ''
    http_headers: dict[str, str] = field(default_factory=dict)


def _split_extinf_display_name(extinf_line: str) -> tuple[str, str]:
    """Split an #EXTINF line into (metadata_part, display_name) respecting quotes."""
    in_quotes = False
    for idx, ch in enumerate(extinf_line):
        if ch == '"':
            in_quotes = not in_quotes
        elif ch == ',' and not in_quotes:
            return extinf_line[:idx], extinf_line[idx + 1 :].strip()
    return extinf_line, ''


def _is_valid_stream_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
    except ValueError:
        return False
    return parsed.scheme in {'http', 'https'} and bool(parsed.netloc)


def _normalize_primary_token(raw_value: str, *, sep: str = ';') -> str:
    if not raw_value:
        return ''
    first = raw_value.split(sep)[0].strip()
    return first


def _infer_country(raw_country: str, tvg_id: str) -> str:
    explicit = _normalize_primary_token(raw_country).upper()[:16]
    if explicit:
        return explicit
    match = _TVG_ID_COUNTRY_PATTERN.search(tvg_id)
    if match:
        return match.group(1).upper()
    return ''


def parse_m3u(content: str, fallback_category: str = 'General') -> list[ParsedChannel]:
    """Parse an Extended M3U playlist string into deduplicated ParsedChannel entries."""
    cleaned_content = content.lstrip('\ufeff')
    lines = cleaned_content.splitlines()

    channels: list[ParsedChannel] = []
    seen_urls: set[str] = set()

    current_attrs: dict[str, str] | None = None
    current_name: str = ''
    current_headers: dict[str, str] = {}

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue

        if line.startswith('#EXTINF:'):
            meta_part, display_name = _split_extinf_display_name(line)
            attrs = {
                match.group(1).lower(): match.group(2).strip()
                for match in _ATTR_PATTERN.finditer(meta_part)
            }
            current_attrs = attrs
            current_name = display_name or attrs.get('tvg-name', '').strip()
            current_headers = {}
            continue

        if line.startswith('#EXTVLCOPT:') and current_attrs is not None:
            opt = line[len('#EXTVLCOPT:') :].strip()
            key, sep, value = opt.partition('=')
            if sep:
                key_lower = key.strip().lower()
                val = value.strip()
                if key_lower == 'http-user-agent' and val:
                    current_headers['User-Agent'] = val
                elif key_lower in {'http-referrer', 'http-referer'} and val:
                    current_headers['Referer'] = val
            continue

        if line.startswith('#'):
            continue

        if current_attrs is None:
            continue

        stream_url = line
        attrs = current_attrs
        headers = dict(current_headers)
        name = current_name

        # Reset state for next entry regardless of whether this URL is kept
        current_attrs = None
        current_name = ''
        current_headers = {}

        if not _is_valid_stream_url(stream_url) or stream_url in seen_urls:
            continue

        raw_group = attrs.get('group-title', '')
        category_name = (
            _normalize_primary_token(raw_group)
            or fallback_category.strip()
            or 'General'
        )
        tvg_id = attrs.get('tvg-id', '').strip()[:255]
        raw_country = attrs.get('tvg-country', '')
        country = _infer_country(raw_country, tvg_id)
        language = _normalize_primary_token(attrs.get('tvg-language', ''))[:64]

        logo_url = attrs.get('tvg-logo', '').strip()
        if logo_url and not _is_valid_stream_url(logo_url):
            logo_url = ''

        resolved_name = (name or 'Unnamed Channel')[:255]
        seen_urls.add(stream_url)

        channels.append(
            ParsedChannel(
                name=resolved_name,
                stream_url=stream_url[:1000],
                tvg_id=tvg_id,
                logo_url=logo_url[:1000],
                category_name=category_name[:100],
                country=country,
                language=language,
                http_headers=headers,
            )
        )

    return channels

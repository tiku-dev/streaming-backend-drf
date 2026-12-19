import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone as dt_timezone
import re
import threading

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.db.models import Q
from django.utils import timezone
from django.utils.dateparse import parse_datetime
import httpx

from channels.models import Channel, PlaylistSource, SportEvent, SportEventStream
from channels.services.m3u_parser import parse_m3u

DEFAULT_WINDOW_HOURS = 24
SPORTS_SYNC_CACHE_KEY = 'livetv:sports:sync_meta'
SPORTS_CHANNEL_EXPANSION_CACHE_KEY = 'livetv:sports:channels_expanded'
_SYNC_LOCK = threading.Lock()

# Ordered roughly by global match popularity for tie-breaking / ranking.
DEFAULT_ESPN_LEAGUES = [
    ('soccer', 'uefa.champions', 'Soccer', 'UEFA Champions League'),
    ('soccer', 'eng.1', 'Soccer', 'Premier League'),
    ('soccer', 'esp.1', 'Soccer', 'La Liga'),
    ('soccer', 'uefa.europa', 'Soccer', 'UEFA Europa League'),
    ('soccer', 'ita.1', 'Soccer', 'Serie A'),
    ('soccer', 'ger.1', 'Soccer', 'Bundesliga'),
    ('soccer', 'fra.1', 'Soccer', 'Ligue 1'),
    ('soccer', 'eng.fa', 'Soccer', 'FA Cup'),
    ('soccer', 'usa.1', 'Soccer', 'MLS'),
    ('basketball', 'nba', 'Basketball', 'NBA'),
    ('football', 'nfl', 'Football', 'NFL'),
    ('hockey', 'nhl', 'Hockey', 'NHL'),
    ('mma', 'ufc', 'MMA', 'UFC'),
    ('racing', 'f1', 'Racing', 'Formula 1'),
]

LEAGUE_POPULARITY_ORDER = [row[3] for row in DEFAULT_ESPN_LEAGUES]

_POPULAR_THESPORTSDB_LEAGUES = {
    'english premier league': ('Soccer', 'Premier League'),
    'premier league': ('Soccer', 'Premier League'),
    'spanish la liga': ('Soccer', 'La Liga'),
    'la liga': ('Soccer', 'La Liga'),
    'uefa champions league': ('Soccer', 'UEFA Champions League'),
    'uefa europa league': ('Soccer', 'UEFA Europa League'),
    'italian serie a': ('Soccer', 'Serie A'),
    'serie a': ('Soccer', 'Serie A'),
    'german bundesliga': ('Soccer', 'Bundesliga'),
    'bundesliga': ('Soccer', 'Bundesliga'),
    'french ligue 1': ('Soccer', 'Ligue 1'),
    'ligue 1': ('Soccer', 'Ligue 1'),
    'english fa cup': ('Soccer', 'FA Cup'),
    'american major league soccer': ('Soccer', 'MLS'),
    'nba': ('Basketball', 'NBA'),
    'nfl': ('Football', 'NFL'),
    'nhl': ('Hockey', 'NHL'),
    'ufc': ('MMA', 'UFC'),
    'formula 1': ('Racing', 'Formula 1'),
}

_BROADCAST_ALIASES = {
    'espn deportes': ['espn deportes'],
    'espn+': ['espn plus', 'espn+'],
    'espn2': ['espn2', 'espn 2'],
    'espn': ['espn', 'espn2', 'espn3', 'espn deportes'],
    'bein sports': ['bein sports', 'bein sport'],
    'bein': ['bein sports', 'bein sport'],
    'sky sports': ['sky sports', 'sky sport'],
    'tnt sports': ['tnt sports', 'tnt sport'],
    'tnt': ['tnt sports', 'tnt sport'],
    'fox sports': ['fox sports', 'fs1', 'fs2'],
    'fs1': ['fox sports 1', 'fs1'],
    'nbc': ['nbc', 'nbc sports'],
    'peacock': ['peacock'],
    'usa network': ['usa network'],
    'cbs sports': ['cbs sports', 'golazo'],
    'cbs': ['cbs sports', 'cbs'],
    'paramount+': ['paramount+', 'cbs sports golazo'],
    'dazn': ['dazn'],
    'tudn': ['tudn'],
    'eurosport': ['eurosport'],
    'tsn': ['tsn'],
    'sportsnet': ['sportsnet'],
    'canal+': ['canal+'],
    'supersport': ['supersport'],
    'nba tv': ['nba tv'],
    'nfl network': ['nfl network'],
    'nhl network': ['nhl network'],
    'msgsn': ['msgsn', 'msg'],
    'altitude sports': ['altitude'],
    'scripps sports': ['scripps'],
}

_NON_LIVE_CHANNEL_WORDS = {
    'news',
    'highlights',
    'highlight',
    'radio',
    'podcast',
    'betting',
    'promo',
    'trailer',
    'shop',
}

_NOISE_TOKENS = {
    'tv',
    'hd',
    'sd',
    'uhd',
    '4k',
    'live',
    'plus',
    'fc',
    'cf',
    'sc',
    'ac',
    'de',
    'la',
    'el',
    'the',
    'and',
    'app',
    'web',
    'stream',
    'channel',
    'network',
    'sports',
    'sport',
    'united',
    'city',
    'club',
}


@dataclass(frozen=True)
class ParsedSportEvent:
    """Normalized sports fixture extracted from an external sports feed."""

    external_id: str
    title: str
    sport: str
    league: str
    home_team: str = ''
    away_team: str = ''
    home_logo: str = ''
    away_logo: str = ''
    home_score: str = ''
    away_score: str = ''
    status: str = SportEvent.STATUS_UPCOMING
    status_detail: str = ''
    start_time: datetime = field(default_factory=lambda: timezone.now())
    broadcast_names: list[str] = field(default_factory=list)


@dataclass
class SportsSyncSummary:
    """Aggregate statistics returned by external sports sync operations."""

    leagues_processed: int = 0
    failed_leagues: int = 0
    parsed_events: int = 0
    created_events: int = 0
    updated_events: int = 0
    purged_samples: int = 0
    pruned_stale: int = 0
    last_synced_at: str = ''
    source_summary: str = ''
    warning: str = ''


def _parse_espn_datetime(raw: str | None) -> datetime:
    if raw:
        parsed = parse_datetime(raw)
        if parsed is not None:
            if timezone.is_naive(parsed):
                return timezone.make_aware(parsed, dt_timezone.utc)
            return parsed
    return timezone.now()


def _target_espn_dates(window_hours: int = DEFAULT_WINDOW_HOURS) -> list[str]:
    now = timezone.now()
    start_day = (now - timedelta(hours=6)).date()
    end_day = (now + timedelta(hours=max(1, window_hours) + 6)).date()
    dates: list[str] = []
    cur = start_day
    while cur <= end_day:
        dates.append(cur.strftime('%Y%m%d'))
        cur += timedelta(days=1)
    return dates


def _is_within_window(
    event: ParsedSportEvent,
    *,
    now: datetime,
    window_hours: int = DEFAULT_WINDOW_HOURS,
    exclude_finished: bool = False,
) -> bool:
    if event.status == SportEvent.STATUS_LIVE:
        return True
    if event.status == SportEvent.STATUS_FINISHED:
        return not exclude_finished
    lower = now - timedelta(hours=2)
    upper = now + timedelta(hours=max(1, window_hours))
    return lower <= event.start_time <= upper


def _extract_broadcast_names(competition: dict) -> list[str]:
    names: list[str] = []
    seen: set[str] = set()

    for b in competition.get('broadcasts') or []:
        for raw_name in b.get('names') or []:
            clean = str(raw_name).strip()
            if clean and clean.lower() not in seen:
                seen.add(clean.lower())
                names.append(clean)

    for gb in competition.get('geoBroadcasts') or []:
        media = gb.get('media') or {}
        clean = str(media.get('shortName') or media.get('name') or '').strip()
        if clean and clean.lower() not in seen:
            seen.add(clean.lower())
            names.append(clean)

    return names


def parse_espn_scoreboard(
    payload: dict,
    *,
    sport: str,
    league: str,
    league_code: str,
) -> list[ParsedSportEvent]:
    """Parse ESPN scoreboard JSON into ParsedSportEvent objects."""
    events_raw = payload.get('events') or []
    parsed_events: list[ParsedSportEvent] = []

    for ev in events_raw:
        event_id = str(ev.get('id') or '').strip()
        if not event_id:
            continue

        competitions = ev.get('competitions') or []
        comp = competitions[0] if competitions else {}
        competitors = comp.get('competitors') or []

        def _team_info(comp_item: dict | None) -> tuple[str, str, str]:
            if not comp_item:
                return '', '', ''
            team = comp_item.get('team') or comp_item.get('athlete') or {}
            name = str(
                team.get('displayName')
                or team.get('shortDisplayName')
                or team.get('fullName')
                or team.get('name')
                or ''
            ).strip()
            logo = str(
                team.get('logo') or (comp_item.get('flag') or {}).get('href') or ''
            ).strip()
            score = str(comp_item.get('score') or '').strip()
            return name[:120], logo[:1000], score[:16]

        home_team = ''
        away_team = ''
        home_logo = ''
        away_logo = ''
        home_score = ''
        away_score = ''

        if len(competitors) == 2:
            home_comp = next(
                (c for c in competitors if c.get('homeAway') == 'home'),
                competitors[0],
            )
            away_comp = next(
                (c for c in competitors if c.get('homeAway') == 'away'),
                competitors[1],
            )
            home_team, home_logo, home_score = _team_info(home_comp)
            away_team, away_logo, away_score = _team_info(away_comp)

        status_obj = comp.get('status') or ev.get('status') or {}
        status_type = status_obj.get('type') or {}
        state = str(status_type.get('state') or 'pre').lower()

        if state == 'in':
            status_val = SportEvent.STATUS_LIVE
        elif state == 'post':
            status_val = SportEvent.STATUS_FINISHED
        else:
            status_val = SportEvent.STATUS_UPCOMING
            home_score = ''
            away_score = ''

        status_detail = str(
            status_type.get('shortDetail')
            or status_type.get('description')
            or ''
        ).strip()[:120]

        if home_team and away_team:
            title = f'{home_team} vs {away_team}'
        else:
            title = str(ev.get('name') or 'Sports Event').strip()

        start_time = _parse_espn_datetime(comp.get('date') or ev.get('date'))
        broadcast_names = _extract_broadcast_names(comp)

        parsed_events.append(
            ParsedSportEvent(
                external_id=f'espn:{league_code}:{event_id}'[:120],
                title=title[:255],
                sport=sport[:64],
                league=league[:100],
                home_team=home_team,
                away_team=away_team,
                home_logo=home_logo,
                away_logo=away_logo,
                home_score=home_score,
                away_score=away_score,
                status=status_val,
                status_detail=status_detail,
                start_time=start_time,
                broadcast_names=broadcast_names,
            )
        )

    return parsed_events


def _parse_thesportsdb_datetime(item: dict) -> datetime:
    ts = str(item.get('strTimestamp') or '').strip()
    if ts:
        parsed = parse_datetime(ts)
        if parsed is not None:
            if timezone.is_naive(parsed):
                return timezone.make_aware(parsed, dt_timezone.utc)
            return parsed

    date_part = str(item.get('dateEvent') or '').strip()
    time_part = str(item.get('strTime') or '00:00:00').strip()[:8]
    if date_part:
        combined = parse_datetime(f'{date_part}T{time_part or "00:00:00"}Z')
        if combined is not None:
            if timezone.is_naive(combined):
                return timezone.make_aware(combined, dt_timezone.utc)
            return combined
    return timezone.now()


def parse_thesportsdb_events(payload: dict) -> list[ParsedSportEvent]:
    """Parse TheSportsDB eventsday JSON keeping curated popular leagues."""
    events_raw = payload.get('events') or []
    parsed_events: list[ParsedSportEvent] = []

    for item in events_raw:
        if not isinstance(item, dict):
            continue
        raw_league = str(item.get('strLeague') or '').strip().lower()
        canonical = _POPULAR_THESPORTSDB_LEAGUES.get(raw_league)
        if canonical is None:
            continue

        sport_label, league_label = canonical
        event_id = str(item.get('idEvent') or '').strip()
        if not event_id:
            continue

        home_team = str(item.get('strHomeTeam') or '').strip()[:120]
        away_team = str(item.get('strAwayTeam') or '').strip()[:120]
        title = (
            f'{home_team} vs {away_team}'
            if home_team and away_team
            else str(item.get('strEvent') or 'Sports Event').strip()
        )

        raw_status = str(item.get('strStatus') or '').strip().lower()
        if raw_status in {'ft', 'finished', 'aet', 'pen', 'match finished'}:
            status_val = SportEvent.STATUS_FINISHED
        elif raw_status in {'live', 'in progress', '1h', '2h', 'ht', 'et', 'bt'}:
            status_val = SportEvent.STATUS_LIVE
        else:
            status_val = SportEvent.STATUS_UPCOMING

        home_score = (
            str(item.get('intHomeScore') or '').strip()[:16]
            if status_val == SportEvent.STATUS_LIVE
            else ''
        )
        away_score = (
            str(item.get('intAwayScore') or '').strip()[:16]
            if status_val == SportEvent.STATUS_LIVE
            else ''
        )
        start_time = _parse_thesportsdb_datetime(item)
        status_detail = (
            str(item.get('strStatus') or '').strip()
            or start_time.strftime('%H:%M UTC')
        )[:120]

        raw_tv = str(item.get('strTVStation') or '').strip()
        broadcast_names = [
            part.strip()
            for part in re.split(r'[,/|]+', raw_tv)
            if part.strip()
        ]

        parsed_events.append(
            ParsedSportEvent(
                external_id=f'tsdb:{event_id}'[:120],
                title=title[:255],
                sport=sport_label[:64],
                league=league_label[:100],
                home_team=home_team,
                away_team=away_team,
                home_logo=str(item.get('strHomeTeamBadge') or '').strip()[:1000],
                away_logo=str(item.get('strAwayTeamBadge') or '').strip()[:1000],
                home_score=home_score,
                away_score=away_score,
                status=status_val,
                status_detail=status_detail,
                start_time=start_time,
                broadcast_names=broadcast_names,
            )
        )

    return parsed_events


_TEAM_DEDUP_STRIP = {'fc', 'cf', 'sc', 'ac', 'afc', 'club', 'de', 'la', 'el'}


def _normalize_team_key(name: str) -> str:
    cleaned = re.sub(r'[^a-z0-9\s]+', ' ', name.lower())
    tokens = [t for t in cleaned.split() if t and t not in _TEAM_DEDUP_STRIP]
    return ' '.join(tokens)


def deduplicate_parsed_events(
    primary: list[ParsedSportEvent],
    secondary: list[ParsedSportEvent],
) -> list[ParsedSportEvent]:
    """Combine ESPN (primary) and TheSportsDB (secondary) without duplicate fixtures."""
    combined = list(primary)
    existing_keys: list[tuple[frozenset[str], datetime]] = []

    for ev in primary:
        if ev.home_team and ev.away_team:
            pair = frozenset(
                {_normalize_team_key(ev.home_team), _normalize_team_key(ev.away_team)}
            )
            if '' not in pair:
                existing_keys.append((pair, ev.start_time))

    for ev in secondary:
        if ev.home_team and ev.away_team:
            pair = frozenset(
                {_normalize_team_key(ev.home_team), _normalize_team_key(ev.away_team)}
            )
            duplicate = any(
                key_pair == pair
                and abs((ev.start_time - key_time).total_seconds()) <= 10800
                for key_pair, key_time in existing_keys
            )
            if duplicate:
                continue
        combined.append(ev)

    return combined


def _contains_whole_phrase(text: str, phrase: str) -> bool:
    clean_phrase = re.sub(r'[^a-z0-9\s+]+', ' ', phrase.lower()).strip()
    if len(clean_phrase) < 3:
        return False
    pattern = r'(?<![a-z0-9])' + re.escape(clean_phrase) + r'(?![a-z0-9])'
    return bool(re.search(pattern, text))


def _channel_matches_both_teams(
    channel_name_low: str,
    home_team: str,
    away_team: str,
) -> bool:
    home_key = _normalize_team_key(home_team)
    away_key = _normalize_team_key(away_team)
    if len(home_key) < 3 or len(away_key) < 3 or home_key == away_key:
        return False
    home_tokens = [t for t in home_key.split() if len(t) >= 3]
    away_tokens = [t for t in away_key.split() if len(t) >= 3]
    if not home_tokens or not away_tokens:
        return False
    home_ok = all(_contains_whole_phrase(channel_name_low, t) for t in home_tokens)
    away_ok = all(_contains_whole_phrase(channel_name_low, t) for t in away_tokens)
    return home_ok and away_ok


def _broadcaster_phrases_for_event(parsed: ParsedSportEvent) -> list[str]:
    phrases: list[str] = []
    for raw in parsed.broadcast_names:
        low = raw.lower().strip()
        if not low:
            continue
        cleaned = re.sub(r'[^a-z0-9\s+]+', ' ', low).strip()
        if len(cleaned) >= 3 and cleaned not in _NOISE_TOKENS:
            phrases.append(cleaned)
        for prefix, aliases in sorted(
            _BROADCAST_ALIASES.items(),
            key=lambda kv: len(kv[0]),
            reverse=True,
        ):
            if _contains_whole_phrase(low, prefix) or prefix == low:
                phrases.extend(aliases)
                break
    return list(dict.fromkeys(phrases))


def match_channels_for_event(
    parsed: ParsedSportEvent,
    online_channels: list[Channel],
    *,
    max_matches: int = 10,
) -> list[Channel]:
    """
    Strictly match online channels for a single event:
    - Direct event-titled channels containing both home and away teams, OR
    - Exact word-boundary matches against the event's listed TV broadcasters,
      excluding non-live news/highlight/radio channels.
    """
    phrases = _broadcaster_phrases_for_event(parsed)
    broadcaster_expects_news = any('news' in p for p in phrases)

    matched: list[Channel] = []
    for ch in online_channels:
        ch_low = ch.name.lower()
        ch_norm = re.sub(r'[^a-z0-9\s+]+', ' ', ch_low)

        if _channel_matches_both_teams(ch_norm, parsed.home_team, parsed.away_team):
            matched.append(ch)
            if len(matched) >= max_matches:
                break
            continue

        if not phrases:
            continue

        ch_words = set(ch_norm.split())
        if not broadcaster_expects_news and (ch_words & _NON_LIVE_CHANNEL_WORDS):
            continue

        if any(_contains_whole_phrase(ch_norm, phrase) for phrase in phrases):
            matched.append(ch)
            if len(matched) >= max_matches:
                break
    return matched


@dataclass(frozen=True)
class ResolvedMatchStream:
    """Unified verified live stream attached to a broadcasting SportEvent."""

    id: int
    name: str
    stream_url: str
    logo_url: str
    category: dict | None
    country: str
    language: str
    http_headers: dict
    is_online: bool
    last_checked: object
    report_count: int
    quality: str
    match_source: str  # 'event_stream' | 'linked'
    can_favorite: bool
    can_report: bool


def resolve_event_channels(
    event: SportEvent,
    *,
    max_total: int = 12,
) -> list[ResolvedMatchStream]:
    """
    Return verified live streams strictly associated with a single SportEvent.
    - Matches NOT yet live (status != 'live') always return [].
    - Never pads with generic unrelated fallback sports channels.
    """
    if event.status != SportEvent.STATUS_LIVE:
        return []

    resolved: list[ResolvedMatchStream] = []
    seen_urls: set[str] = set()

    event_streams = [
        es
        for es in event.event_streams.all()
        if es.is_active
    ]
    event_streams.sort(key=lambda es: (es.display_order, es.name.lower(), es.id))

    for es in event_streams:
        if es.stream_url in seen_urls:
            continue
        seen_urls.add(es.stream_url)
        resolved.append(
            ResolvedMatchStream(
                id=-es.id,
                name=es.name,
                stream_url=es.stream_url,
                logo_url='',
                category={
                    'id': 0,
                    'name': event.league or event.sport or 'Live Match',
                    'slug': 'live-match',
                },
                country='',
                language=es.language,
                http_headers=es.http_headers or {},
                is_online=True,
                last_checked=es.updated_at,
                report_count=0,
                quality=es.quality,
                match_source='event_stream',
                can_favorite=False,
                can_report=False,
            )
        )
        if len(resolved) >= max_total:
            return resolved

    linked = [ch for ch in event.channels.all() if ch.is_online]
    linked.sort(key=lambda c: (c.name.lower(), c.id))
    for ch in linked:
        if ch.stream_url in seen_urls:
            continue
        seen_urls.add(ch.stream_url)
        cat_dict = (
            {
                'id': ch.category.id,
                'name': ch.category.name,
                'slug': ch.category.slug,
            }
            if ch.category is not None
            else None
        )
        resolved.append(
            ResolvedMatchStream(
                id=ch.id,
                name=ch.name,
                stream_url=ch.stream_url,
                logo_url=ch.logo_url,
                category=cat_dict,
                country=ch.country,
                language=ch.language,
                http_headers=ch.http_headers or {},
                is_online=ch.is_online,
                last_checked=ch.last_checked,
                report_count=ch.report_count,
                quality='',
                match_source='linked',
                can_favorite=True,
                can_report=True,
            )
        )
        if len(resolved) >= max_total:
            break

    return resolved


def fetch_espn_scoreboard(
    sport_slug: str,
    league_code: str,
    *,
    date_str: str | None = None,
    timeout: float = 10.0,
) -> dict:
    url = (
        f'https://site.api.espn.com/apis/site/v2/sports/'
        f'{sport_slug}/{league_code}/scoreboard'
    )
    params = {'limit': 100}
    if date_str:
        params['dates'] = date_str
    with httpx.Client(follow_redirects=True, timeout=timeout) as client:
        response = client.get(url, params=params)
        response.raise_for_status()
        return response.json()


async def _fetch_espn_league_day_async(
    client: httpx.AsyncClient,
    sport_slug: str,
    league_code: str,
    sport_label: str,
    league_label: str,
    *,
    day_str: str,
) -> tuple[str, bool, list[ParsedSportEvent]]:
    url = (
        f'https://site.api.espn.com/apis/site/v2/sports/'
        f'{sport_slug}/{league_code}/scoreboard'
    )
    params = {'limit': 100, 'dates': day_str}
    try:
        response = await client.get(url, params=params)
        response.raise_for_status()
        parsed = parse_espn_scoreboard(
            response.json(),
            sport=sport_label,
            league=league_label,
            league_code=league_code,
        )
        return league_code, True, parsed
    except (httpx.HTTPError, ValueError):
        return league_code, False, []


async def _fetch_thesportsdb_window_async(
    client: httpx.AsyncClient,
    *,
    dates: list[str],
) -> tuple[bool, list[ParsedSportEvent]]:
    results: list[ParsedSportEvent] = []
    any_ok = False
    for day_str in dates:
        url = f'https://www.thesportsdb.com/api/v1/json/123/eventsday.php?d={day_str}'
        try:
            response = await client.get(url)
            response.raise_for_status()
            any_ok = True
            results.extend(parse_thesportsdb_events(response.json()))
        except (httpx.HTTPError, ValueError):
            continue
    return any_ok, results


async def _fetch_all_external_async(
    *,
    targets: list[tuple[str, str, str, str]],
    date_str: str | None,
    window_hours: int,
    include_thesportsdb: bool,
    timeout: float,
) -> tuple[int, int, list[ParsedSportEvent], list[ParsedSportEvent]]:
    espn_dates = [date_str] if date_str else _target_espn_dates(window_hours)

    async with httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client:
        espn_tasks = [
            _fetch_espn_league_day_async(
                client,
                sport_slug,
                league_code,
                sport_label,
                league_label,
                day_str=day_str,
            )
            for sport_slug, league_code, sport_label, league_label in targets
            for day_str in espn_dates
        ]

        tsdb_task = None
        if include_thesportsdb:
            now = timezone.now()
            days = sorted(
                {
                    now.strftime('%Y-%m-%d'),
                    (now + timedelta(hours=window_hours)).strftime('%Y-%m-%d'),
                }
            )
            tsdb_task = _fetch_thesportsdb_window_async(client, dates=days)

        espn_results = await asyncio.gather(*espn_tasks, return_exceptions=True)
        tsdb_ok = False
        tsdb_events: list[ParsedSportEvent] = []
        if tsdb_task is not None:
            try:
                tsdb_ok, tsdb_events = await tsdb_task
            except Exception:
                tsdb_ok = False

    league_success: dict[str, bool] = {row[1]: False for row in targets}
    by_external_id: dict[str, ParsedSportEvent] = {}

    for res in espn_results:
        if isinstance(res, Exception):
            continue
        code, ok, parsed = res
        if ok:
            league_success[code] = True
            for item in parsed:
                by_external_id[item.external_id] = item

    leagues_ok = sum(1 for ok in league_success.values() if ok)
    leagues_failed = sum(1 for ok in league_success.values() if not ok)
    espn_events = list(by_external_id.values())

    if tsdb_ok and leagues_ok == 0:
        # Count TheSportsDB as a processed external source when ESPN is offline.
        leagues_ok = 1

    return leagues_ok, leagues_failed, espn_events, tsdb_events


def _run_coro_sync(coro):
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)

    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(lambda: asyncio.run(coro)).result()


def _maybe_expand_sports_channels(min_online_sports: int = 5) -> None:
    """Optionally top up online sports channels from iptv-org-sports when scarce."""
    if not getattr(settings, 'SPORTS_AUTO_SYNC', True):
        return
    if cache.get(SPORTS_CHANNEL_EXPANSION_CACHE_KEY):
        return
    online_count = Channel.objects.filter(
        category__slug='sports', is_online=True
    ).count()
    if online_count >= min_online_sports:
        cache.set(SPORTS_CHANNEL_EXPANSION_CACHE_KEY, True, 900)
        return

    cache.set(SPORTS_CHANNEL_EXPANSION_CACHE_KEY, True, 900)
    try:
        from channels.services.defaults import seed_default_sources
        from channels.services.sync_service import sync_playlist_url

        source = PlaylistSource.objects.filter(slug='iptv-org-sports').first()
        if source is None:
            seed_default_sources()
            source = PlaylistSource.objects.filter(slug='iptv-org-sports').first()
        if source is None:
            return
        sync_playlist_url(
            source.url,
            default_category_name=source.default_category_name or 'Sports',
            source=source,
            concurrency=25,
            timeout=3.5,
            limit=60,
        )
    except Exception:
        # Never block sports fixture rendering if playlist expansion fails.
        return


def upsert_sport_events(
    parsed_events: list[ParsedSportEvent],
    *,
    exclude_finished: bool = False,
    window_hours: int | None = None,
    replace_existing_external_channels: bool = False,
) -> tuple[int, int]:
    """Upsert SportEvent rows and auto-link matching online broadcast channels."""
    if not parsed_events:
        return 0, 0

    now = timezone.now()
    online_channels = list(
        Channel.objects.filter(is_online=True)
        .select_related('category')
        .order_by('name', 'id')
    )
    created = 0
    updated = 0

    with transaction.atomic():
        for item in parsed_events:
            if exclude_finished and item.status == SportEvent.STATUS_FINISHED:
                continue
            if window_hours is not None and not _is_within_window(
                item,
                now=now,
                window_hours=window_hours,
                exclude_finished=exclude_finished,
            ):
                continue

            event, was_created = SportEvent.objects.update_or_create(
                external_id=item.external_id,
                defaults={
                    'title': item.title,
                    'sport': item.sport,
                    'league': item.league,
                    'home_team': item.home_team,
                    'away_team': item.away_team,
                    'home_logo': item.home_logo,
                    'away_logo': item.away_logo,
                    'home_score': item.home_score,
                    'away_score': item.away_score,
                    'status': item.status,
                    'status_detail': item.status_detail,
                    'start_time': item.start_time,
                    'broadcast_names': item.broadcast_names,
                },
            )
            matched = match_channels_for_event(item, online_channels)
            if replace_existing_external_channels:
                event.channels.set(matched)
            elif matched:
                event.channels.add(*matched)

            if was_created:
                created += 1
            else:
                updated += 1

    return created, updated


def sync_espn_leagues(
    *,
    league_codes: list[str] | None = None,
    date_str: str | None = None,
    window_hours: int = DEFAULT_WINDOW_HOURS,
    exclude_finished: bool = True,
    include_thesportsdb: bool = True,
    expand_channels: bool = False,
    timeout: float = 8.0,
) -> SportsSyncSummary:
    """
    Concurrently sync live and upcoming fixtures from ESPN Scoreboard
    and TheSportsDB (when needed) within the configured upcoming hour window.
    """
    targets = list(DEFAULT_ESPN_LEAGUES)
    if league_codes:
        wanted = {code.strip().lower() for code in league_codes if code.strip()}
        targets = [row for row in DEFAULT_ESPN_LEAGUES if row[1].lower() in wanted]

    if not targets and not include_thesportsdb:
        return SportsSyncSummary()

    if expand_channels:
        _maybe_expand_sports_channels()

    leagues_ok, leagues_failed, espn_events, tsdb_events = _run_coro_sync(
        _fetch_all_external_async(
            targets=targets,
            date_str=date_str,
            window_hours=window_hours,
            include_thesportsdb=include_thesportsdb and not bool(league_codes),
            timeout=timeout,
        )
    )

    now = timezone.now()
    merged = deduplicate_parsed_events(espn_events, tsdb_events)
    filtered = [
        ev
        for ev in merged
        if _is_within_window(
            ev,
            now=now,
            window_hours=window_hours,
            exclude_finished=exclude_finished,
        )
    ]

    summary = SportsSyncSummary(
        leagues_processed=leagues_ok,
        failed_leagues=leagues_failed,
        parsed_events=len(filtered),
        last_synced_at=now.isoformat(),
    )

    if leagues_ok == 0:
        summary.warning = (
            'Could not reach external sports APIs (ESPN / TheSportsDB). '
            'Check server internet access and try refreshing again.'
        )
        return summary

    _, purged_map = SportEvent.objects.filter(
        external_id__startswith='sample:'
    ).delete()
    summary.purged_samples = purged_map.get(SportEvent._meta.label, 0)

    cutoff_upper = now + timedelta(hours=max(1, window_hours))
    cutoff_lower = now - timedelta(hours=3)
    stale_qs = SportEvent.objects.filter(
        Q(external_id__startswith='espn:') | Q(external_id__startswith='tsdb:')
    ).filter(
        Q(status=SportEvent.STATUS_FINISHED)
        | (
            Q(status=SportEvent.STATUS_UPCOMING)
            & (Q(start_time__gt=cutoff_upper) | Q(start_time__lt=cutoff_lower))
        )
    )
    _, pruned_map = stale_qs.delete()
    summary.pruned_stale = pruned_map.get(SportEvent._meta.label, 0)

    stale_streams_qs = SportEventStream.objects.filter(
        event__status=SportEvent.STATUS_FINISHED
    ).exclude(source_tag=SportEventStream.SOURCE_MANUAL)
    stale_streams_qs.delete()

    created, updated = upsert_sport_events(
        filtered,
        exclude_finished=exclude_finished,
        window_hours=window_hours,
        replace_existing_external_channels=True,
    )
    summary.created_events = created
    summary.updated_events = updated
    summary.source_summary = 'ESPN Scoreboard + TheSportsDB'

    if getattr(settings, 'EVENT_STREAM_API_URL', ''):
        try:
            sync_event_streams_from_api()
        except Exception:
            pass

    if leagues_failed > 0:
        summary.warning = (
            f'Synced {leagues_ok} feeds; {leagues_failed} external feed(s) timed out.'
        )

    cache.set(
        SPORTS_SYNC_CACHE_KEY,
        {
            'last_synced_at': summary.last_synced_at,
            'timestamp': now.timestamp(),
            'warning': summary.warning,
            'window_hours': window_hours,
            'ok': True,
        },
        timeout=1800,
    )
    return summary


def _extract_team_pair_from_entry(entry: dict) -> tuple[str, str]:
    home = str(entry.get('home_team') or entry.get('homeTeam') or '').strip()
    away = str(entry.get('away_team') or entry.get('awayTeam') or '').strip()
    if home and away:
        return home, away
    title = str(entry.get('title') or entry.get('name') or '').strip()
    parts = re.split(r'\s+(?:vs\.?|v\.?|@|-)\s+', title, maxsplit=1, flags=re.IGNORECASE)
    if len(parts) == 2:
        return parts[0].strip(), parts[1].strip()
    return '', ''


def _match_live_event_for_title(
    live_events: list[SportEvent],
    *,
    external_id: str = '',
    title: str = '',
    home_team: str = '',
    away_team: str = '',
) -> SportEvent | None:
    if external_id:
        exact = next((ev for ev in live_events if ev.external_id == external_id), None)
        if exact is not None:
            return exact

    if home_team and away_team:
        target_pair = frozenset(
            {_normalize_team_key(home_team), _normalize_team_key(away_team)}
        )
        if '' not in target_pair:
            for ev in live_events:
                if ev.home_team and ev.away_team:
                    ev_pair = frozenset(
                        {_normalize_team_key(ev.home_team), _normalize_team_key(ev.away_team)}
                    )
                    if ev_pair == target_pair:
                        return ev

    if title:
        low_norm = re.sub(r'[^a-z0-9\s+]+', ' ', title.lower())
        for ev in live_events:
            if ev.home_team and ev.away_team and _channel_matches_both_teams(
                low_norm, ev.home_team, ev.away_team
            ):
                return ev
    return None


def sync_event_streams_from_payload(
    payload,
    *,
    source_tag: str = SportEventStream.SOURCE_EXTERNAL_API,
) -> int:
    """Attach match-specific stream URLs from an external JSON payload to live matches."""
    if isinstance(payload, list):
        entries = payload
    elif isinstance(payload, dict):
        entries = (
            payload.get('events')
            or payload.get('matches')
            or payload.get('results')
            or []
        )
    else:
        return 0

    live_events = list(SportEvent.objects.filter(status=SportEvent.STATUS_LIVE))
    if not live_events:
        return 0

    attached = 0
    with transaction.atomic():
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            ext_id = str(entry.get('external_id') or '').strip()
            title = str(entry.get('title') or entry.get('name') or '').strip()
            home_team, away_team = _extract_team_pair_from_entry(entry)
            matched_event = _match_live_event_for_title(
                live_events,
                external_id=ext_id,
                title=title,
                home_team=home_team,
                away_team=away_team,
            )
            if matched_event is None:
                continue

            raw_streams = entry.get('streams') or entry.get('channels') or []
            if not isinstance(raw_streams, list):
                continue

            valid_streams = []
            for idx, item in enumerate(raw_streams):
                if not isinstance(item, dict):
                    continue
                url = str(item.get('stream_url') or item.get('url') or '').strip()
                if not (url.startswith('http://') or url.startswith('https://')):
                    continue
                headers = item.get('http_headers') or item.get('headers') or {}
                if not isinstance(headers, dict):
                    headers = {}
                valid_streams.append(
                    SportEventStream(
                        event=matched_event,
                        name=str(item.get('name') or f'Stream {idx + 1}')[:160],
                        stream_url=url[:1000],
                        http_headers=headers,
                        language=str(item.get('language') or '')[:64],
                        quality=str(item.get('quality') or '')[:32],
                        source_tag=source_tag,
                        is_active=True,
                        display_order=idx,
                    )
                )

            SportEventStream.objects.filter(
                event=matched_event, source_tag=source_tag
            ).delete()
            if valid_streams:
                SportEventStream.objects.bulk_create(valid_streams, ignore_conflicts=True)
                attached += len(valid_streams)

    return attached


def sync_event_streams_from_api(
    *,
    api_url: str | None = None,
    api_key: str | None = None,
    timeout: float | None = None,
) -> int:
    url = (api_url if api_url is not None else getattr(settings, 'EVENT_STREAM_API_URL', '')).strip()
    if not url:
        return 0
    key = (api_key if api_key is not None else getattr(settings, 'EVENT_STREAM_API_KEY', '')).strip()
    req_timeout = timeout or float(getattr(settings, 'EVENT_STREAM_API_TIMEOUT', 6.0))
    headers = {}
    if key:
        headers['Authorization'] = f'Bearer {key}'
        headers['X-API-Key'] = key
    with httpx.Client(follow_redirects=True, timeout=req_timeout, headers=headers) as client:
        response = client.get(url)
        response.raise_for_status()
        payload = response.json()
    return sync_event_streams_from_payload(payload)


def ingest_event_m3u_streams(
    m3u_url: str,
    *,
    timeout: float = 12.0,
) -> int:
    """Import an event M3U playlist and bind match-titled feeds strictly to live matches."""
    with httpx.Client(follow_redirects=True, timeout=timeout) as client:
        response = client.get(m3u_url)
        response.raise_for_status()
        parsed_channels = parse_m3u(response.text, fallback_category='Sports')

    live_events = list(SportEvent.objects.filter(status=SportEvent.STATUS_LIVE))
    if not live_events or not parsed_channels:
        return 0

    by_event_id: dict[int, list[SportEventStream]] = {}
    for ch in parsed_channels:
        matched_event = _match_live_event_for_title(live_events, title=ch.name)
        if matched_event is None:
            continue
        items = by_event_id.setdefault(matched_event.id, [])
        items.append(
            SportEventStream(
                event=matched_event,
                name=ch.name[:160],
                stream_url=ch.stream_url[:1000],
                http_headers=ch.http_headers or {},
                language=ch.language[:64],
                quality='',
                source_tag=SportEventStream.SOURCE_M3U_MATCH,
                is_active=True,
                display_order=len(items),
            )
        )

    if not by_event_id:
        return 0

    attached = 0
    with transaction.atomic():
        for event_id, rows in by_event_id.items():
            SportEventStream.objects.filter(
                event_id=event_id, source_tag=SportEventStream.SOURCE_M3U_MATCH
            ).delete()
            SportEventStream.objects.bulk_create(rows, ignore_conflicts=True)
            attached += len(rows)
    return attached


def ensure_sports_events_fresh(
    *,
    force: bool = False,
    ttl_seconds: int = 300,
    window_hours: int = DEFAULT_WINDOW_HOURS,
) -> dict:
    """
    Keep real external fixtures fresh automatically using a TTL cache and
    single-flight lock so normal API requests never repeatedly stampede ESPN.
    """
    if not force and not getattr(settings, 'SPORTS_AUTO_SYNC', True):
        return cache.get(SPORTS_SYNC_CACHE_KEY) or {}

    meta = cache.get(SPORTS_SYNC_CACHE_KEY) or {}
    now_ts = timezone.now().timestamp()
    has_real_active_events = (
        SportEvent.objects.exclude(external_id__startswith='sample:')
        .exclude(status=SportEvent.STATUS_FINISHED)
        .exists()
    )

    if not force:
        last_ts = float(meta.get('timestamp') or 0)
        if meta.get('ok') and has_real_active_events and (now_ts - last_ts) < ttl_seconds:
            return meta
        # Avoid blocking every request for timeouts if an offline failure occurred just now.
        if not meta.get('ok') and meta.get('timestamp') and (now_ts - last_ts) < 60:
            return meta

    with _SYNC_LOCK:
        meta = cache.get(SPORTS_SYNC_CACHE_KEY) or {}
        now_ts = timezone.now().timestamp()
        has_real_active_events = (
            SportEvent.objects.exclude(external_id__startswith='sample:')
            .exclude(status=SportEvent.STATUS_FINISHED)
            .exists()
        )
        if not force:
            last_ts = float(meta.get('timestamp') or 0)
            if meta.get('ok') and has_real_active_events and (now_ts - last_ts) < ttl_seconds:
                return meta
            if not meta.get('ok') and meta.get('timestamp') and (now_ts - last_ts) < 60:
                return meta

        summary = sync_espn_leagues(
            window_hours=window_hours,
            exclude_finished=True,
            include_thesportsdb=True,
            expand_channels=False,
            timeout=6.5,
        )
        if summary.leagues_processed == 0:
            fail_meta = {
                'last_synced_at': meta.get('last_synced_at', ''),
                'timestamp': timezone.now().timestamp(),
                'warning': summary.warning,
                'window_hours': window_hours,
                'ok': False,
                'summary': summary,
            }
            cache.set(
                SPORTS_SYNC_CACHE_KEY,
                {k: v for k, v in fail_meta.items() if k != 'summary'},
                timeout=300,
            )
            return fail_meta

        fresh_meta = cache.get(SPORTS_SYNC_CACHE_KEY) or {}
        return {**fresh_meta, 'summary': summary}


def seed_sample_sports_events() -> tuple[int, int]:
    """Seed sample live & upcoming matches strictly for explicit offline dev testing."""
    now = timezone.now()
    samples = [
        ParsedSportEvent(
            external_id='sample:el-clasico',
            title='Real Madrid vs Barcelona',
            sport='Soccer',
            league='La Liga',
            home_team='Real Madrid',
            away_team='Barcelona',
            home_score='2',
            away_score='1',
            status=SportEvent.STATUS_LIVE,
            status_detail="68'",
            start_time=now - timedelta(minutes=70),
            broadcast_names=['ESPN', 'beIN SPORTS', 'Real Madrid TV'],
        ),
        ParsedSportEvent(
            external_id='sample:arsenal-liverpool',
            title='Arsenal vs Liverpool',
            sport='Soccer',
            league='Premier League',
            home_team='Arsenal',
            away_team='Liverpool',
            home_score='1',
            away_score='1',
            status=SportEvent.STATUS_LIVE,
            status_detail='HT',
            start_time=now - timedelta(minutes=50),
            broadcast_names=['NBC', 'Sky Sports', 'USA Network'],
        ),
        ParsedSportEvent(
            external_id='sample:lakers-celtics',
            title='Los Angeles Lakers vs Boston Celtics',
            sport='Basketball',
            league='NBA',
            home_team='Los Angeles Lakers',
            away_team='Boston Celtics',
            status=SportEvent.STATUS_UPCOMING,
            status_detail='Tonight 8:30 PM',
            start_time=now + timedelta(hours=3),
            broadcast_names=['ESPN', 'TNT'],
        ),
        ParsedSportEvent(
            external_id='sample:inter-juventus',
            title='Inter Milan vs Juventus',
            sport='Soccer',
            league='Serie A',
            home_team='Inter Milan',
            away_team='Juventus',
            status=SportEvent.STATUS_UPCOMING,
            status_detail='Tomorrow',
            start_time=now + timedelta(hours=18),
            broadcast_names=['CBS Sports Golazo', 'Paramount+'],
        ),
    ]
    return upsert_sport_events(samples)

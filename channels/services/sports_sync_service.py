from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone as dt_timezone
import re

from django.db import transaction
from django.utils import timezone
from django.utils.dateparse import parse_datetime
import httpx

from channels.models import Channel, SportEvent

DEFAULT_ESPN_LEAGUES = [
    ('soccer', 'esp.1', 'Soccer', 'La Liga'),
    ('soccer', 'eng.1', 'Soccer', 'Premier League'),
    ('soccer', 'uefa.champions', 'Soccer', 'UEFA Champions League'),
    ('soccer', 'ita.1', 'Soccer', 'Serie A'),
    ('soccer', 'ger.1', 'Soccer', 'Bundesliga'),
    ('soccer', 'fra.1', 'Soccer', 'Ligue 1'),
    ('soccer', 'usa.1', 'Soccer', 'MLS'),
    ('basketball', 'nba', 'Basketball', 'NBA'),
    ('football', 'nfl', 'Football', 'NFL'),
]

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
}


@dataclass(frozen=True)
class ParsedSportEvent:
    """Normalized sports fixture extracted from an ESPN scoreboard payload."""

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
    start_time: datetime = field(
        default_factory=lambda: timezone.now()
    )
    broadcast_names: list[str] = field(default_factory=list)


@dataclass
class SportsSyncSummary:
    """Aggregate statistics returned by sync_sports_events."""

    leagues_processed: int = 0
    failed_leagues: int = 0
    parsed_events: int = 0
    created_events: int = 0
    updated_events: int = 0


def _parse_espn_datetime(raw: str | None) -> datetime:
    if raw:
        parsed = parse_datetime(raw)
        if parsed is not None:
            if timezone.is_naive(parsed):
                return timezone.make_aware(parsed, dt_timezone.utc)
            return parsed
    return timezone.now()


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

        home_comp = next(
            (c for c in competitors if c.get('homeAway') == 'home'),
            competitors[0] if len(competitors) > 0 else None,
        )
        away_comp = next(
            (c for c in competitors if c.get('homeAway') == 'away'),
            competitors[1] if len(competitors) > 1 else None,
        )

        def _team_info(comp_item: dict | None) -> tuple[str, str, str]:
            if not comp_item:
                return '', '', ''
            team = comp_item.get('team') or {}
            name = str(
                team.get('displayName')
                or team.get('shortDisplayName')
                or team.get('name')
                or ''
            ).strip()
            logo = str(team.get('logo') or '').strip()
            score = str(comp_item.get('score') or '').strip()
            return name[:120], logo[:1000], score[:16]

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


def _extract_match_keywords(parsed: ParsedSportEvent) -> list[str]:
    phrases: list[str] = []
    for raw in [
        *parsed.broadcast_names,
        parsed.home_team,
        parsed.away_team,
    ]:
        cleaned = re.sub(r'[^a-z0-9\s]+', ' ', raw.lower()).strip()
        if not cleaned:
            continue
        if len(cleaned) >= 3 and cleaned not in _NOISE_TOKENS:
            phrases.append(cleaned)
        for token in cleaned.split():
            if len(token) >= 3 and token not in _NOISE_TOKENS:
                phrases.append(token)
    return list(dict.fromkeys(phrases))


def match_channels_for_event(
    parsed: ParsedSportEvent,
    online_channels: list[Channel],
    *,
    max_matches: int = 8,
) -> list[Channel]:
    """Find online channels whose names match event broadcasters or teams."""
    keywords = _extract_match_keywords(parsed)
    if not keywords:
        return []

    matched: list[Channel] = []
    for ch in online_channels:
        name_norm = re.sub(r'[^a-z0-9\s]+', ' ', ch.name.lower())
        padded = f' {name_norm} '
        if any(f' {kw} ' in padded or kw in name_norm for kw in keywords):
            matched.append(ch)
            if len(matched) >= max_matches:
                break
    return matched


def resolve_event_channels(
    event: SportEvent,
    *,
    fallback_sports_channels: list[Channel] | None = None,
    min_channels: int = 2,
    max_total: int = 10,
) -> list[tuple[Channel, str]]:
    """
    Return ordered (channel, match_source) tuples for a SportEvent.
    Explicitly linked online channels come first ('linked'), supplemented by
    online sports-category channels ('fallback') when fewer than min_channels
    direct links are online.
    """
    linked = [
        ch
        for ch in event.channels.all()
        if ch.is_online
    ]
    linked.sort(key=lambda c: (c.name.lower(), c.id))
    resolved: list[tuple[Channel, str]] = [
        (ch, 'linked') for ch in linked[:max_total]
    ]

    if len(resolved) >= min_channels:
        return resolved

    if fallback_sports_channels is None:
        fallback_sports_channels = list(
            Channel.objects.filter(
                category__slug='sports',
                is_online=True,
            )
            .select_related('category')
            .order_by('name', 'id')[:max_total]
        )

    seen_ids = {ch.id for ch, _ in resolved}
    for ch in fallback_sports_channels:
        if ch.id in seen_ids or not ch.is_online:
            continue
        resolved.append((ch, 'fallback'))
        seen_ids.add(ch.id)
        if len(resolved) >= max_total:
            break

    return resolved


def fetch_espn_scoreboard(
    sport_slug: str,
    league_code: str,
    *,
    date_str: str | None = None,
    timeout: float = 12.0,
) -> dict:
    url = (
        f'https://site.api.espn.com/apis/site/v2/sports/'
        f'{sport_slug}/{league_code}/scoreboard'
    )
    params = {'limit': 50}
    if date_str:
        params['dates'] = date_str
    with httpx.Client(follow_redirects=True, timeout=timeout) as client:
        response = client.get(url, params=params)
        response.raise_for_status()
        return response.json()


def upsert_sport_events(
    parsed_events: list[ParsedSportEvent],
    *,
    exclude_finished: bool = False,
) -> tuple[int, int]:
    """Upsert SportEvent rows and auto-link matching online broadcast channels."""
    if not parsed_events:
        return 0, 0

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
            if matched:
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
    exclude_finished: bool = False,
) -> SportsSyncSummary:
    """Sync live and upcoming fixtures from curated ESPN scoreboard feeds."""
    targets = DEFAULT_ESPN_LEAGUES
    if league_codes:
        wanted = {code.strip().lower() for code in league_codes if code.strip()}
        targets = [row for row in DEFAULT_ESPN_LEAGUES if row[1].lower() in wanted]

    summary = SportsSyncSummary()
    for sport_slug, league_code, sport_label, league_label in targets:
        try:
            payload = fetch_espn_scoreboard(
                sport_slug,
                league_code,
                date_str=date_str,
            )
            parsed = parse_espn_scoreboard(
                payload,
                sport=sport_label,
                league=league_label,
                league_code=league_code,
            )
            created, updated = upsert_sport_events(
                parsed,
                exclude_finished=exclude_finished,
            )
            summary.leagues_processed += 1
            summary.parsed_events += len(parsed)
            summary.created_events += created
            summary.updated_events += updated
        except (httpx.HTTPError, ValueError):
            summary.failed_leagues += 1

    return summary


def seed_sample_sports_events() -> tuple[int, int]:
    """Seed realistic sample live & upcoming matches for offline/local verification."""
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

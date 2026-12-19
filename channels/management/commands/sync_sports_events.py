from django.core.management.base import BaseCommand

from channels.services.sports_sync_service import (
    DEFAULT_WINDOW_HOURS,
    ingest_event_m3u_streams,
    seed_sample_sports_events,
    sync_espn_leagues,
)


class Command(BaseCommand):
    help = 'Sync live and upcoming sports events from ESPN and TheSportsDB.'

    def add_arguments(self, parser):
        parser.add_argument(
            '--league',
            nargs='*',
            default=None,
            help='Optional ESPN league codes (e.g. esp.1 eng.1 uefa.champions nba).',
        )
        parser.add_argument(
            '--date',
            type=str,
            default=None,
            help='Optional date filter in YYYYMMDD format.',
        )
        parser.add_argument(
            '--window-hours',
            type=int,
            default=DEFAULT_WINDOW_HOURS,
            help='Include upcoming matches starting within the next N hours (default 24).',
        )
        parser.add_argument(
            '--keep-finished',
            action='store_true',
            help='Keep already-finished events instead of skipping them.',
        )
        parser.add_argument(
            '--expand-channels',
            action='store_true',
            help='Also expand online iptv-org sports channels when fewer than 5 exist.',
        )
        parser.add_argument(
            '--event-m3u',
            type=str,
            default='',
            help='Optional event M3U URL whose match-titled streams bind onto live games.',
        )
        parser.add_argument(
            '--seed-sample',
            action='store_true',
            help='Seed sample live and upcoming sports events for offline testing only.',
        )

    def handle(self, *args, **options):
        if options['seed_sample']:
            created, updated = seed_sample_sports_events()
            self.stdout.write(
                self.style.SUCCESS(
                    f'Sample sports events synced: created={created}, updated={updated}'
                )
            )
            return

        summary = sync_espn_leagues(
            league_codes=options['league'],
            date_str=options['date'],
            window_hours=max(1, options['window_hours']),
            exclude_finished=not options['keep_finished'],
            expand_channels=options['expand_channels'],
        )
        m3u_attached = 0
        if options['event_m3u']:
            m3u_attached = ingest_event_m3u_streams(options['event_m3u'])
        self.stdout.write(
            self.style.SUCCESS(
                f'Sports sync complete: leagues={summary.leagues_processed}, '
                f'failed_leagues={summary.failed_leagues}, parsed={summary.parsed_events}, '
                f'created={summary.created_events}, updated={summary.updated_events}, '
                f'purged_samples={summary.purged_samples}, pruned_stale={summary.pruned_stale}, '
                f'event_m3u_streams={m3u_attached}'
            )
        )

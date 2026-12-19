from django.core.management.base import BaseCommand

from channels.services.sports_sync_service import (
    seed_sample_sports_events,
    sync_espn_leagues,
)


class Command(BaseCommand):
    help = 'Sync live and upcoming sports events from ESPN scoreboard endpoints.'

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
            '--exclude-finished',
            action='store_true',
            help='Skip finished events during ingestion.',
        )
        parser.add_argument(
            '--seed-sample',
            action='store_true',
            help='Seed sample live and upcoming sports events for local testing.',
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
            exclude_finished=options['exclude_finished'],
        )
        self.stdout.write(
            self.style.SUCCESS(
                f'Sports sync complete: leagues={summary.leagues_processed}, '
                f'failed_leagues={summary.failed_leagues}, parsed={summary.parsed_events}, '
                f'created={summary.created_events}, updated={summary.updated_events}'
            )
        )

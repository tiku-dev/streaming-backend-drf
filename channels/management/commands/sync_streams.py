from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.utils import timezone
import httpx

from channels.models import PlaylistSource
from channels.services.defaults import seed_default_sources
from channels.services.sync_service import (
    SyncSummary,
    recheck_existing_channels,
    sync_playlist_url,
)


class Command(BaseCommand):
    help = 'Sync M3U playlists into the database and check stream health.'

    def add_arguments(self, parser):
        parser.add_argument(
            '--source',
            type=str,
            help='Slug of a specific active PlaylistSource to sync.',
        )
        parser.add_argument(
            '--url',
            type=str,
            help='Sync a custom M3U URL directly without using PlaylistSource.',
        )
        parser.add_argument(
            '--category',
            type=str,
            default='General',
            help='Fallback category name when using --url.',
        )
        parser.add_argument(
            '--seed-defaults',
            action='store_true',
            help='Seed or update curated iptv-org PlaylistSource rows.',
        )
        parser.add_argument(
            '--skip-health-check',
            action='store_true',
            help='Skip concurrent stream probing during sync.',
        )
        parser.add_argument(
            '--recheck-only',
            action='store_true',
            help='Only re-check channels already stored in the database.',
        )
        parser.add_argument(
            '--concurrency',
            type=int,
            default=getattr(settings, 'SYNC_CONCURRENCY', 25),
            help='Maximum concurrent HTTP probes.',
        )
        parser.add_argument(
            '--timeout',
            type=float,
            default=getattr(settings, 'SYNC_TIMEOUT_SECONDS', 4.0),
            help='Timeout in seconds per stream check.',
        )
        parser.add_argument(
            '--limit-per-source',
            type=int,
            default=None,
            help='Optional max channels to ingest per playlist source.',
        )

    def handle(self, *args, **options):
        concurrency = options['concurrency']
        timeout = options['timeout']
        skip_health = options['skip_health_check']
        limit = options['limit_per_source']

        if options['recheck_only']:
            summary = recheck_existing_channels(
                concurrency=concurrency,
                timeout=timeout,
                limit=limit,
            )
            self._print_summary(summary)
            return

        if options['url']:
            summary = sync_playlist_url(
                options['url'],
                fallback_category=options['category'],
                skip_health_check=skip_health,
                concurrency=concurrency,
                timeout=timeout,
                limit=limit,
            )
            self._print_summary(summary)
            return

        if options['seed_defaults'] or not PlaylistSource.objects.exists():
            seeded = seed_default_sources()
            self.stdout.write(
                self.style.NOTICE(f'Seeded {len(seeded)} default playlist sources.')
            )

        sources_qs = PlaylistSource.objects.filter(is_active=True)
        if options['source']:
            sources_qs = sources_qs.filter(slug=options['source'])
            if not sources_qs.exists():
                raise CommandError(
                    f"No active PlaylistSource found with slug '{options['source']}'."
                )

        aggregate = SyncSummary()
        for source in sources_qs:
            self.stdout.write(f'Syncing {source.name} ({source.url})...')
            try:
                part = sync_playlist_url(
                    source.url,
                    source=source,
                    fallback_category=source.default_category_name or source.name,
                    skip_health_check=skip_health,
                    concurrency=concurrency,
                    timeout=timeout,
                    limit=limit,
                )
                source.last_synced_at = timezone.now()
                source.last_sync_error = ''
                source.save(update_fields=['last_synced_at', 'last_sync_error'])

                aggregate.sources_processed += part.sources_processed
                aggregate.parsed_channels += part.parsed_channels
                aggregate.created_channels += part.created_channels
                aggregate.updated_channels += part.updated_channels
                aggregate.online_channels += part.online_channels
                aggregate.offline_channels += part.offline_channels
            except (httpx.HTTPError, ValueError) as exc:
                aggregate.failed_sources += 1
                source.last_sync_error = str(exc)
                source.save(update_fields=['last_sync_error'])
                self.stderr.write(
                    self.style.ERROR(f'Failed to sync {source.slug}: {exc}')
                )

        self._print_summary(aggregate)

    def _print_summary(self, summary: SyncSummary) -> None:
        self.stdout.write(
            self.style.SUCCESS(
                f'Sync complete: sources={summary.sources_processed}, '
                f'parsed={summary.parsed_channels}, created={summary.created_channels}, '
                f'updated={summary.updated_channels}, online={summary.online_channels}, '
                f'offline={summary.offline_channels}, failed_sources={summary.failed_sources}'
            )
        )

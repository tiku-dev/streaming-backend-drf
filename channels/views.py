from datetime import timedelta

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.db.models import Case, Count, F, IntegerField, Prefetch, Q, Value, When
from django.shortcuts import get_object_or_404
from django.utils import timezone
from rest_framework import generics, status
from rest_framework.response import Response
from rest_framework.throttling import ScopedRateThrottle
from rest_framework.views import APIView

from .filters import ChannelFilter, SportEventFilter
from .models import Category, Channel, SportEvent, SportEventStream, StreamReport
from .serializers import (
    CategorySerializer,
    ChannelSerializer,
    SportEventDetailSerializer,
    SportEventListSerializer,
    StreamReportInputSerializer,
)
from .services.sports_sync_service import (
    DEFAULT_WINDOW_HOURS,
    LEAGUE_POPULARITY_ORDER,
    SPORTS_SYNC_CACHE_KEY,
    ensure_sports_events_fresh,
)


class HealthCheckView(APIView):
    """Lightweight connectivity & catalog status endpoint."""

    def get(self, request):
        online_channels = Channel.objects.filter(is_online=True).count()
        return Response(
            {
                'status': 'ok',
                'online_channels': online_channels,
            }
        )


class CategoryListView(generics.ListAPIView):
    """List channel categories with online channel counts."""

    serializer_class = CategorySerializer
    pagination_class = None

    def get_queryset(self):
        include_empty = (
            self.request.query_params.get('include_empty', '').lower() == 'true'
        )
        queryset = Category.objects.annotate(
            online_channel_count=Count(
                'channels',
                filter=Q(channels__is_online=True),
            )
        ).order_by('display_order', 'name')

        if not include_empty:
            queryset = queryset.filter(online_channel_count__gt=0)
        return queryset


class CountryListView(APIView):
    """List distinct non-empty ISO country codes for online channels."""

    def get(self, request):
        countries = list(
            Channel.objects.filter(is_online=True)
            .exclude(country='')
            .values_list('country', flat=True)
            .distinct()
            .order_by('country')
        )
        return Response({'countries': countries})


class ChannelListView(generics.ListAPIView):
    """Paginated list of channels with category, country, and search filtering."""

    serializer_class = ChannelSerializer
    filterset_class = ChannelFilter
    search_fields = ['name', 'category__name', 'country', 'language']
    ordering_fields = ['name', 'created_at', 'last_checked']
    ordering = ['name', 'id']

    def get_queryset(self):
        queryset = Channel.objects.select_related('category')
        include_offline = (
            self.request.query_params.get('include_offline', '').lower() == 'true'
        )
        has_ids_filter = bool(self.request.query_params.get('ids', '').strip())
        if not include_offline and not has_ids_filter:
            queryset = queryset.filter(is_online=True)
        return queryset


class ChannelDetailView(generics.RetrieveAPIView):
    """Retrieve details for a single channel."""

    queryset = Channel.objects.select_related('category')
    serializer_class = ChannelSerializer


class ReportChannelView(APIView):
    """Flag a broken or unreachable stream and mark offline above threshold."""

    throttle_classes = [ScopedRateThrottle]
    throttle_scope = 'report'

    def post(self, request, pk):
        channel = get_object_or_404(Channel, pk=pk)
        serializer = StreamReportInputSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)

        reason = serializer.validated_data.get(
            'reason', StreamReport.REASON_OFFLINE
        )
        details = serializer.validated_data.get('details', '').strip()
        threshold = max(1, int(getattr(settings, 'STREAM_REPORT_THRESHOLD', 1)))
        now = timezone.now()

        with transaction.atomic():
            StreamReport.objects.create(
                channel=channel,
                reason=reason,
                details=details,
            )
            Channel.objects.filter(pk=channel.pk).update(
                report_count=F('report_count') + 1,
                last_reported_at=now,
            )
            channel.refresh_from_db(fields=['report_count', 'is_online'])
            if channel.report_count >= threshold and channel.is_online:
                channel.is_online = False
                channel.save(update_fields=['is_online', 'updated_at'])

        return Response(
            {
                'id': channel.id,
                'is_online': channel.is_online,
                'report_count': channel.report_count,
                'message': (
                    'Channel flagged offline for verification.'
                    if not channel.is_online
                    else 'Report recorded. Thank you for helping keep streams clean.'
                ),
            },
            status=status.HTTP_200_OK,
        )


def _parse_window_hours(request, default: int = DEFAULT_WINDOW_HOURS) -> int:
    raw = request.query_params.get('window_hours', '').strip()
    if raw.isdigit():
        return max(1, min(168, int(raw)))
    return default


def _league_rank_expression():
    whens = [
        When(league=league_name, then=Value(idx))
        for idx, league_name in enumerate(LEAGUE_POPULARITY_ORDER)
    ]
    return Case(
        *whens,
        default=Value(len(LEAGUE_POPULARITY_ORDER)),
        output_field=IntegerField(),
    )


def _active_sports_queryset(
    *,
    window_hours: int = DEFAULT_WINDOW_HOURS,
    status_param: str = '',
    prefetch_channels: bool = True,
):
    now = timezone.now()
    queryset = SportEvent.objects.all()
    if prefetch_channels:
        queryset = queryset.prefetch_related(
            Prefetch(
                'channels',
                queryset=Channel.objects.filter(is_online=True).select_related(
                    'category'
                ),
            ),
            Prefetch(
                'event_streams',
                queryset=SportEventStream.objects.filter(is_active=True).order_by(
                    'display_order', 'name', 'id'
                ),
            ),
        )

    queryset = queryset.annotate(
        status_rank=Case(
            When(status=SportEvent.STATUS_LIVE, then=Value(0)),
            When(status=SportEvent.STATUS_UPCOMING, then=Value(1)),
            default=Value(2),
            output_field=IntegerField(),
        ),
        league_rank=_league_rank_expression(),
    )

    upcoming_window = Q(
        status=SportEvent.STATUS_UPCOMING,
        start_time__gte=now - timedelta(hours=2),
        start_time__lte=now + timedelta(hours=window_hours),
    )

    clean_status = status_param.strip().lower()
    if clean_status == SportEvent.STATUS_LIVE:
        queryset = queryset.filter(status=SportEvent.STATUS_LIVE)
    elif clean_status == SportEvent.STATUS_UPCOMING:
        queryset = queryset.filter(upcoming_window)
    elif clean_status == SportEvent.STATUS_FINISHED:
        queryset = queryset.filter(status=SportEvent.STATUS_FINISHED)
    elif clean_status == 'all':
        pass
    else:
        queryset = queryset.filter(Q(status=SportEvent.STATUS_LIVE) | upcoming_window)

    return queryset.order_by('status_rank', 'start_time', 'league_rank', 'id')


def _should_auto_sync(request) -> bool:
    return request.query_params.get('auto_sync', '').strip().lower() not in {
        '0',
        'false',
        'no',
    }


class SportFiltersView(APIView):
    """List distinct sports and leagues available across live & 24h upcoming fixtures."""

    def get(self, request):
        window_hours = _parse_window_hours(request)
        if _should_auto_sync(request):
            ensure_sports_events_fresh(
                force=False,
                ttl_seconds=getattr(settings, 'SPORTS_SYNC_TTL_SECONDS', 300),
                window_hours=window_hours,
            )

        active_qs = _active_sports_queryset(
            window_hours=window_hours,
            prefetch_channels=False,
        )
        sports = list(
            active_qs.exclude(sport='')
            .values_list('sport', flat=True)
            .distinct()
            .order_by('sport')
        )
        leagues = list(
            active_qs.exclude(league='')
            .values_list('league', flat=True)
            .distinct()
            .order_by('league')
        )
        meta = cache.get(SPORTS_SYNC_CACHE_KEY) or {}
        online_sports_channels = Channel.objects.filter(
            category__slug='sports', is_online=True
        ).count()
        return Response(
            {
                'sports': sports,
                'leagues': leagues,
                'window_hours': window_hours,
                'last_synced_at': meta.get('last_synced_at', ''),
                'warning': meta.get('warning', ''),
                'online_sports_channels': online_sports_channels,
            }
        )


class SportEventListView(generics.ListAPIView):
    """Paginated list of live and upcoming (24h) sports matches ordered live-first."""

    serializer_class = SportEventListSerializer
    filterset_class = SportEventFilter
    search_fields = ['title', 'home_team', 'away_team', 'league', 'sport']

    def get(self, request, *args, **kwargs):
        window_hours = _parse_window_hours(request)
        if _should_auto_sync(request):
            ensure_sports_events_fresh(
                force=False,
                ttl_seconds=getattr(settings, 'SPORTS_SYNC_TTL_SECONDS', 300),
                window_hours=window_hours,
            )
        return super().get(request, *args, **kwargs)

    def get_queryset(self):
        window_hours = _parse_window_hours(self.request)
        status_param = self.request.query_params.get('status', '')
        return _active_sports_queryset(
            window_hours=window_hours,
            status_param=status_param,
            prefetch_channels=True,
        )


class SportEventSyncView(APIView):
    """Force an on-demand external sports feed sync for live and next-24h matches."""

    def post(self, request):
        window_hours = _parse_window_hours(request)
        result = ensure_sports_events_fresh(
            force=True,
            window_hours=window_hours,
        )
        summary = result.get('summary')
        active_qs = _active_sports_queryset(
            window_hours=window_hours,
            prefetch_channels=False,
        )
        live_count = active_qs.filter(status=SportEvent.STATUS_LIVE).count()
        upcoming_count = active_qs.filter(status=SportEvent.STATUS_UPCOMING).count()
        online_sports_channels = Channel.objects.filter(
            category__slug='sports', is_online=True
        ).count()

        return Response(
            {
                'synced': bool(summary and summary.leagues_processed > 0),
                'leagues_processed': summary.leagues_processed if summary else 0,
                'failed_leagues': summary.failed_leagues if summary else 0,
                'parsed_events': summary.parsed_events if summary else 0,
                'created_events': summary.created_events if summary else 0,
                'updated_events': summary.updated_events if summary else 0,
                'purged_samples': summary.purged_samples if summary else 0,
                'pruned_stale': summary.pruned_stale if summary else 0,
                'live_count': live_count,
                'upcoming_count': upcoming_count,
                'sports_channels_online': online_sports_channels,
                'window_hours': window_hours,
                'last_synced_at': result.get('last_synced_at', ''),
                'warning': result.get('warning', ''),
            },
            status=status.HTTP_200_OK,
        )


class SportEventDetailView(generics.RetrieveAPIView):
    """Retrieve a single sports event returning verified live match streams only when live."""

    serializer_class = SportEventDetailSerializer

    def get_queryset(self):
        return SportEvent.objects.prefetch_related(
            Prefetch(
                'channels',
                queryset=Channel.objects.filter(is_online=True).select_related(
                    'category'
                ),
            ),
            Prefetch(
                'event_streams',
                queryset=SportEventStream.objects.filter(is_active=True).order_by(
                    'display_order', 'name', 'id'
                ),
            ),
        )


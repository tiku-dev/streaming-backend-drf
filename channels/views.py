from django.conf import settings
from django.db import transaction
from django.db.models import Case, Count, F, IntegerField, Prefetch, Q, Value, When
from django.shortcuts import get_object_or_404
from django.utils import timezone
from rest_framework import generics, status
from rest_framework.response import Response
from rest_framework.throttling import ScopedRateThrottle
from rest_framework.views import APIView

from .filters import ChannelFilter, SportEventFilter
from .models import Category, Channel, SportEvent, StreamReport
from .serializers import (
    CategorySerializer,
    ChannelSerializer,
    SportEventDetailSerializer,
    SportEventListSerializer,
    StreamReportInputSerializer,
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


def _online_sports_fallback_pool() -> list[Channel]:
    return list(
        Channel.objects.filter(category__slug='sports', is_online=True)
        .select_related('category')
        .order_by('name', 'id')[:10]
    )


class SportFiltersView(APIView):
    """List distinct sports and leagues available across active fixtures."""

    def get(self, request):
        active_qs = SportEvent.objects.exclude(status=SportEvent.STATUS_FINISHED)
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
        return Response({'sports': sports, 'leagues': leagues})


class SportEventListView(generics.ListAPIView):
    """Paginated list of live and upcoming sports matches ordered live-first."""

    serializer_class = SportEventListSerializer
    filterset_class = SportEventFilter
    search_fields = ['title', 'home_team', 'away_team', 'league', 'sport']

    def get_serializer_context(self):
        context = super().get_serializer_context()
        context['fallback_sports_channels'] = _online_sports_fallback_pool()
        return context

    def get_queryset(self):
        queryset = SportEvent.objects.prefetch_related(
            Prefetch(
                'channels',
                queryset=Channel.objects.filter(is_online=True).select_related(
                    'category'
                ),
            )
        ).annotate(
            status_rank=Case(
                When(status=SportEvent.STATUS_LIVE, then=Value(0)),
                When(status=SportEvent.STATUS_UPCOMING, then=Value(1)),
                default=Value(2),
                output_field=IntegerField(),
            )
        )

        status_param = self.request.query_params.get('status', '').strip().lower()
        if status_param in {
            SportEvent.STATUS_LIVE,
            SportEvent.STATUS_UPCOMING,
            SportEvent.STATUS_FINISHED,
        }:
            queryset = queryset.filter(status=status_param)
        elif status_param != 'all':
            queryset = queryset.exclude(status=SportEvent.STATUS_FINISHED)

        return queryset.order_by('status_rank', 'start_time', 'id')


class SportEventDetailView(generics.RetrieveAPIView):
    """Retrieve a single sports event with all selectable online channels."""

    serializer_class = SportEventDetailSerializer

    def get_serializer_context(self):
        context = super().get_serializer_context()
        context['fallback_sports_channels'] = _online_sports_fallback_pool()
        return context

    def get_queryset(self):
        return SportEvent.objects.prefetch_related(
            Prefetch(
                'channels',
                queryset=Channel.objects.filter(is_online=True).select_related(
                    'category'
                ),
            )
        )


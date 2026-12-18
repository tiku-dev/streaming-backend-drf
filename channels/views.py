from django.conf import settings
from django.db import transaction
from django.db.models import Count, F, Q
from django.shortcuts import get_object_or_404
from django.utils import timezone
from rest_framework import generics, status
from rest_framework.response import Response
from rest_framework.throttling import ScopedRateThrottle
from rest_framework.views import APIView

from .filters import ChannelFilter
from .models import Category, Channel, StreamReport
from .serializers import (
    CategorySerializer,
    ChannelSerializer,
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

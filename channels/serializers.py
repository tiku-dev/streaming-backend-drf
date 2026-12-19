from rest_framework import serializers

from .models import Category, Channel, SportEvent, StreamReport
from .services.sports_sync_service import resolve_event_channels


class CategorySerializer(serializers.ModelSerializer):
    """Serializer for channel categories with online channel count."""

    online_channel_count = serializers.IntegerField(read_only=True, default=0)

    class Meta:
        model = Category
        fields = ['id', 'name', 'slug', 'online_channel_count']


class ChannelSummaryCategorySerializer(serializers.ModelSerializer):
    """Compact nested category representation on channel payloads."""

    class Meta:
        model = Category
        fields = ['id', 'name', 'slug']


class ChannelSerializer(serializers.ModelSerializer):
    """Serializer for live TV channel items and details."""

    category = ChannelSummaryCategorySerializer(read_only=True)

    class Meta:
        model = Channel
        fields = [
            'id',
            'name',
            'tvg_id',
            'stream_url',
            'logo_url',
            'category',
            'country',
            'language',
            'http_headers',
            'is_online',
            'last_checked',
            'report_count',
        ]


class StreamReportInputSerializer(serializers.Serializer):
    """Input payload for reporting a broken or unreachable stream."""

    reason = serializers.ChoiceField(
        choices=StreamReport.REASON_CHOICES,
        default=StreamReport.REASON_OFFLINE,
        required=False,
    )
    details = serializers.CharField(
        max_length=255,
        required=False,
        allow_blank=True,
        default='',
    )


class SportEventListSerializer(serializers.ModelSerializer):
    """Serializer for listing live and upcoming sports fixtures."""

    channel_count = serializers.SerializerMethodField()
    matched_channel_count = serializers.SerializerMethodField()

    class Meta:
        model = SportEvent
        fields = [
            'id',
            'title',
            'sport',
            'league',
            'home_team',
            'away_team',
            'home_logo',
            'away_logo',
            'home_score',
            'away_score',
            'status',
            'status_detail',
            'start_time',
            'broadcast_names',
            'channel_count',
            'matched_channel_count',
        ]

    def _get_resolved(self, obj):
        cache_map = self.context.setdefault('_resolved_event_channels', {})
        if obj.id not in cache_map:
            cache_map[obj.id] = resolve_event_channels(obj)
        return cache_map[obj.id]

    def get_channel_count(self, obj) -> int:
        return len(self._get_resolved(obj))

    def get_matched_channel_count(self, obj) -> int:
        return len(self._get_resolved(obj))


class SportEventDetailSerializer(SportEventListSerializer):
    """Detailed SportEvent payload returning verified match streams only when live."""

    channels = serializers.SerializerMethodField()

    class Meta(SportEventListSerializer.Meta):
        fields = [*SportEventListSerializer.Meta.fields, 'channels']

    def get_channels(self, obj) -> list[dict]:
        resolved = self._get_resolved(obj)
        dt_field = serializers.DateTimeField()
        items: list[dict] = []
        for item in resolved:
            items.append(
                {
                    'id': item.id,
                    'name': item.name,
                    'tvg_id': '',
                    'stream_url': item.stream_url,
                    'logo_url': item.logo_url,
                    'category': item.category,
                    'country': item.country,
                    'language': item.language,
                    'http_headers': item.http_headers,
                    'is_online': item.is_online,
                    'last_checked': (
                        dt_field.to_representation(item.last_checked)
                        if item.last_checked
                        else None
                    ),
                    'report_count': item.report_count,
                    'quality': item.quality,
                    'match_source': item.match_source,
                    'can_favorite': item.can_favorite,
                    'can_report': item.can_report,
                }
            )
        return items


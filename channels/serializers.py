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
            cache_map[obj.id] = resolve_event_channels(
                obj,
                fallback_sports_channels=self.context.get(
                    'fallback_sports_channels'
                ),
            )
        return cache_map[obj.id]

    def get_channel_count(self, obj) -> int:
        return len(self._get_resolved(obj))

    def get_matched_channel_count(self, obj) -> int:
        return sum(1 for _, src in self._get_resolved(obj) if src == 'linked')


class SportEventDetailSerializer(SportEventListSerializer):
    """Detailed SportEvent payload including selectable online channels."""

    channels = serializers.SerializerMethodField()

    class Meta(SportEventListSerializer.Meta):
        fields = [*SportEventListSerializer.Meta.fields, 'channels']

    def get_channels(self, obj) -> list[dict]:
        resolved = self._get_resolved(obj)
        items: list[dict] = []
        for channel, match_source in resolved:
            serialized = ChannelSerializer(channel).data
            serialized['match_source'] = match_source
            items.append(serialized)
        return items


from rest_framework import serializers

from .models import Category, Channel, StreamReport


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

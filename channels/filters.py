import django_filters

from .models import Channel


class ChannelFilter(django_filters.FilterSet):
    """Query parameter filters for the channels list endpoint."""

    category = django_filters.CharFilter(
        field_name='category__slug',
        lookup_expr='iexact',
    )
    country = django_filters.CharFilter(
        field_name='country',
        lookup_expr='iexact',
    )
    language = django_filters.CharFilter(
        field_name='language',
        lookup_expr='icontains',
    )
    ids = django_filters.CharFilter(method='filter_ids')

    class Meta:
        model = Channel
        fields = ['category', 'country', 'language', 'ids']

    def filter_ids(self, queryset, name, value):
        raw_parts = [part.strip() for part in value.split(',') if part.strip()]
        parsed_ids = [int(part) for part in raw_parts if part.isdigit()]
        if not parsed_ids:
            return queryset.none()
        return queryset.filter(id__in=parsed_ids)

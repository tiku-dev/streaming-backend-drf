from django.urls import path

from .views import (
    CategoryListView,
    ChannelDetailView,
    ChannelListView,
    CountryListView,
    HealthCheckView,
    ReportChannelView,
)

urlpatterns = [
    path('health/', HealthCheckView.as_view(), name='api-health'),
    path('categories/', CategoryListView.as_view(), name='category-list'),
    path('countries/', CountryListView.as_view(), name='country-list'),
    path('channels/', ChannelListView.as_view(), name='channel-list'),
    path('channels/<int:pk>/', ChannelDetailView.as_view(), name='channel-detail'),
    path(
        'channels/<int:pk>/report/',
        ReportChannelView.as_view(),
        name='channel-report',
    ),
]

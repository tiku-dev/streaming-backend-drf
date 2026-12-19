from django.urls import path

from .views import (
    CategoryListView,
    ChannelDetailView,
    ChannelListView,
    CountryListView,
    HealthCheckView,
    ReportChannelView,
    SportEventDetailView,
    SportEventListView,
    SportEventSyncView,
    SportFiltersView,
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
    path('sports/', SportEventListView.as_view(), name='sport-event-list'),
    path('sports/filters/', SportFiltersView.as_view(), name='sport-filters'),
    path('sports/sync/', SportEventSyncView.as_view(), name='sport-event-sync'),
    path(
        'sports/<int:pk>/',
        SportEventDetailView.as_view(),
        name='sport-event-detail',
    ),
]

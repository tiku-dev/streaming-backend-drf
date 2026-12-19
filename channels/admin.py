from django.contrib import admin

from .models import Category, Channel, PlaylistSource, SportEvent, StreamReport


@admin.register(PlaylistSource)
class PlaylistSourceAdmin(admin.ModelAdmin):
    list_display = ('name', 'slug', 'is_active', 'last_synced_at')
    list_filter = ('is_active',)
    search_fields = ('name', 'slug', 'url')
    prepopulated_fields = {'slug': ('name',)}


@admin.register(Category)
class CategoryAdmin(admin.ModelAdmin):
    list_display = ('name', 'slug', 'display_order')
    search_fields = ('name', 'slug')
    prepopulated_fields = {'slug': ('name',)}


@admin.register(Channel)
class ChannelAdmin(admin.ModelAdmin):
    list_display = (
        'name',
        'category',
        'country',
        'is_online',
        'report_count',
        'last_checked',
    )
    list_filter = ('is_online', 'category', 'country', 'source')
    search_fields = ('name', 'tvg_id', 'stream_url')
    actions = ['mark_online', 'mark_offline']

    @admin.action(description='Mark selected channels online')
    def mark_online(self, request, queryset):
        queryset.update(is_online=True, report_count=0)

    @admin.action(description='Mark selected channels offline')
    def mark_offline(self, request, queryset):
        queryset.update(is_online=False)


@admin.register(StreamReport)
class StreamReportAdmin(admin.ModelAdmin):
    list_display = ('channel', 'reason', 'details', 'created_at')
    list_filter = ('reason', 'created_at')
    search_fields = ('channel__name', 'details')


@admin.register(SportEvent)
class SportEventAdmin(admin.ModelAdmin):
    list_display = ('title', 'sport', 'league', 'status', 'start_time')
    list_filter = ('status', 'sport', 'league')
    search_fields = ('title', 'home_team', 'away_team', 'league')
    filter_horizontal = ('channels',)


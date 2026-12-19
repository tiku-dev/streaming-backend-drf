from django.db import models


class PlaylistSource(models.Model):
    """An upstream M3U playlist source managed by the backend."""

    name = models.CharField(max_length=120)
    slug = models.SlugField(max_length=120, unique=True)
    url = models.URLField(max_length=500, unique=True)
    default_category_name = models.CharField(max_length=80, blank=True, default='')
    is_active = models.BooleanField(default=True, db_index=True)
    last_synced_at = models.DateTimeField(null=True, blank=True)
    last_sync_error = models.TextField(blank=True, default='')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['name']

    def __str__(self) -> str:
        return self.name


class Category(models.Model):
    """Channel genre or grouping category."""

    name = models.CharField(max_length=100, unique=True)
    slug = models.SlugField(max_length=100, unique=True)
    display_order = models.PositiveIntegerField(default=0)

    class Meta:
        ordering = ['display_order', 'name']
        verbose_name_plural = 'categories'

    def __str__(self) -> str:
        return self.name


class Channel(models.Model):
    """A live broadcast channel and its stream metadata."""

    name = models.CharField(max_length=255, db_index=True)
    tvg_id = models.CharField(max_length=255, blank=True, default='')
    stream_url = models.URLField(max_length=1000, unique=True)
    logo_url = models.URLField(max_length=1000, blank=True, default='')
    category = models.ForeignKey(
        Category,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name='channels',
    )
    source = models.ForeignKey(
        PlaylistSource,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name='channels',
    )
    country = models.CharField(max_length=16, blank=True, default='', db_index=True)
    language = models.CharField(max_length=64, blank=True, default='', db_index=True)
    http_headers = models.JSONField(default=dict, blank=True)
    is_online = models.BooleanField(default=True, db_index=True)
    last_checked = models.DateTimeField(null=True, blank=True)
    last_status_code = models.PositiveSmallIntegerField(null=True, blank=True)
    report_count = models.PositiveIntegerField(default=0)
    last_reported_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ['name', 'id']

    def __str__(self) -> str:
        return self.name


class StreamReport(models.Model):
    """User-submitted broken stream report."""

    REASON_OFFLINE = 'offline'
    REASON_BUFFERING = 'buffering'
    REASON_WRONG_CHANNEL = 'wrong_channel'
    REASON_OTHER = 'other'

    REASON_CHOICES = [
        (REASON_OFFLINE, 'Stream Offline'),
        (REASON_BUFFERING, 'Infinite Buffering'),
        (REASON_WRONG_CHANNEL, 'Wrong Channel'),
        (REASON_OTHER, 'Other'),
    ]

    channel = models.ForeignKey(
        Channel,
        on_delete=models.CASCADE,
        related_name='reports',
    )
    reason = models.CharField(
        max_length=32,
        choices=REASON_CHOICES,
        default=REASON_OFFLINE,
    )
    details = models.CharField(max_length=255, blank=True, default='')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-created_at']

    def __str__(self) -> str:
        return f'{self.channel.name} ({self.reason})'


class SportEvent(models.Model):
    """A live or upcoming sports fixture linked to playable broadcast channels."""

    STATUS_LIVE = 'live'
    STATUS_UPCOMING = 'upcoming'
    STATUS_FINISHED = 'finished'

    STATUS_CHOICES = [
        (STATUS_LIVE, 'Live'),
        (STATUS_UPCOMING, 'Upcoming'),
        (STATUS_FINISHED, 'Finished'),
    ]

    external_id = models.CharField(
        max_length=120, unique=True, null=True, blank=True
    )
    title = models.CharField(max_length=255, db_index=True)
    sport = models.CharField(max_length=64, db_index=True)
    league = models.CharField(max_length=100, db_index=True)
    home_team = models.CharField(max_length=120, blank=True, default='')
    away_team = models.CharField(max_length=120, blank=True, default='')
    home_logo = models.URLField(max_length=1000, blank=True, default='')
    away_logo = models.URLField(max_length=1000, blank=True, default='')
    home_score = models.CharField(max_length=16, blank=True, default='')
    away_score = models.CharField(max_length=16, blank=True, default='')
    status = models.CharField(
        max_length=16,
        choices=STATUS_CHOICES,
        default=STATUS_UPCOMING,
        db_index=True,
    )
    status_detail = models.CharField(max_length=120, blank=True, default='')
    start_time = models.DateTimeField(db_index=True)
    broadcast_names = models.JSONField(default=list, blank=True)
    channels = models.ManyToManyField(
        Channel,
        blank=True,
        related_name='sport_events',
    )
    is_featured = models.BooleanField(default=False)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ['start_time', 'id']

    def __str__(self) -> str:
        return f'{self.title} ({self.league})'


class SportEventStream(models.Model):
    """A playable stream feed explicitly associated with a single SportEvent."""

    SOURCE_MANUAL = 'manual'
    SOURCE_M3U_MATCH = 'm3u_match'
    SOURCE_EXTERNAL_API = 'external_api'

    event = models.ForeignKey(
        SportEvent,
        on_delete=models.CASCADE,
        related_name='event_streams',
    )
    name = models.CharField(max_length=160)
    stream_url = models.URLField(max_length=1000)
    http_headers = models.JSONField(default=dict, blank=True)
    language = models.CharField(max_length=64, blank=True, default='')
    quality = models.CharField(max_length=32, blank=True, default='')
    source_tag = models.CharField(
        max_length=64,
        blank=True,
        default=SOURCE_MANUAL,
    )
    is_active = models.BooleanField(default=True, db_index=True)
    display_order = models.PositiveIntegerField(default=0)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ['display_order', 'name', 'id']
        constraints = [
            models.UniqueConstraint(
                fields=['event', 'stream_url'],
                name='unique_event_stream_url',
            ),
        ]

    def __str__(self) -> str:
        return f'{self.event.title}: {self.name}'


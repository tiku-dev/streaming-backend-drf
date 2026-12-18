from channels.models import PlaylistSource

DEFAULT_PLAYLIST_SOURCES = [
    {
        'name': 'News',
        'slug': 'iptv-org-news',
        'url': 'https://iptv-org.github.io/iptv/categories/news.m3u',
        'default_category_name': 'News',
        'display_order': 1,
    },
    {
        'name': 'Sports',
        'slug': 'iptv-org-sports',
        'url': 'https://iptv-org.github.io/iptv/categories/sports.m3u',
        'default_category_name': 'Sports',
        'display_order': 2,
    },
    {
        'name': 'Movies',
        'slug': 'iptv-org-movies',
        'url': 'https://iptv-org.github.io/iptv/categories/movies.m3u',
        'default_category_name': 'Movies',
        'display_order': 3,
    },
    {
        'name': 'Music',
        'slug': 'iptv-org-music',
        'url': 'https://iptv-org.github.io/iptv/categories/music.m3u',
        'default_category_name': 'Music',
        'display_order': 4,
    },
    {
        'name': 'Documentary',
        'slug': 'iptv-org-documentary',
        'url': 'https://iptv-org.github.io/iptv/categories/documentary.m3u',
        'default_category_name': 'Documentary',
        'display_order': 5,
    },
    {
        'name': 'Kids',
        'slug': 'iptv-org-kids',
        'url': 'https://iptv-org.github.io/iptv/categories/kids.m3u',
        'default_category_name': 'Kids',
        'display_order': 6,
    },
    {
        'name': 'Entertainment',
        'slug': 'iptv-org-entertainment',
        'url': 'https://iptv-org.github.io/iptv/categories/entertainment.m3u',
        'default_category_name': 'Entertainment',
        'display_order': 7,
    },
    {
        'name': 'Science',
        'slug': 'iptv-org-science',
        'url': 'https://iptv-org.github.io/iptv/categories/science.m3u',
        'default_category_name': 'Science',
        'display_order': 8,
    },
]


def seed_default_sources() -> list[PlaylistSource]:
    """Create or update curated iptv-org PlaylistSource entries."""
    sources: list[PlaylistSource] = []
    for item in DEFAULT_PLAYLIST_SOURCES:
        source, _ = PlaylistSource.objects.update_or_create(
            slug=item['slug'],
            defaults={
                'name': item['name'],
                'url': item['url'],
                'default_category_name': item['default_category_name'],
                'is_active': True,
            },
        )
        sources.append(source)
    return sources

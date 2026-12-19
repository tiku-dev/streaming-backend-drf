import asyncio
from unittest.mock import patch

from django.core.cache import cache
from django.core.management import call_command
from django.test import TestCase, override_settings
from django.urls import reverse
import httpx
from rest_framework import status
from rest_framework.test import APITestCase

from channels.models import Category, Channel, PlaylistSource, StreamReport
from channels.services.health_checker import check_single_stream, check_streams_batch
from channels.services.m3u_parser import parse_m3u
from channels.services.sync_service import recheck_existing_channels, upsert_parsed_channels


class M3UParserTests(TestCase):
    def test_parses_standard_iptv_org_entries_and_vlc_opts(self):
        playlist = (
            '\ufeff#EXTM3U\n'
            '#EXTINF:-1 tvg-id="NewsOne.us" tvg-name="News, One" '
            'tvg-logo="https://img.example.com/news.png" tvg-country="us;ca" '
            'tvg-language="English" group-title="News;Politics",News, One (1080p)\n'
            '#EXTVLCOPT:http-user-agent=CustomUA/1.0\n'
            '#EXTVLCOPT:http-referrer=https://example.com/\n'
            'https://stream.example.com/news.m3u8\n'
            '\n'
            '# Duplicate URL should be skipped\n'
            '#EXTINF:-1 group-title="News",News Duplicate\n'
            'https://stream.example.com/news.m3u8\n'
            '\n'
            '# Non-http URL should be skipped\n'
            '#EXTINF:-1 group-title="Sports",Invalid Scheme\n'
            'rtmp://stream.example.com/live\n'
            '\n'
            '#EXTINF:-1 tvg-id="PlusMaisUm.br@HD" tvg-logo="not-a-url" group-title="",Fallback Channel\n'
            'http://stream.example.com/live.m3u8\n'
        )

        parsed = parse_m3u(playlist, fallback_category='Sports')
        self.assertEqual(len(parsed), 2)

        first = parsed[0]
        self.assertEqual(first.name, 'News, One (1080p)')
        self.assertEqual(first.tvg_id, 'NewsOne.us')
        self.assertEqual(first.logo_url, 'https://img.example.com/news.png')
        self.assertEqual(first.category_name, 'News')
        self.assertEqual(first.country, 'US')
        self.assertEqual(first.language, 'English')
        self.assertEqual(
            first.http_headers,
            {'User-Agent': 'CustomUA/1.0', 'Referer': 'https://example.com/'},
        )

        second = parsed[1]
        self.assertEqual(second.name, 'Fallback Channel')
        self.assertEqual(second.category_name, 'Sports')
        self.assertEqual(second.country, 'BR')
        self.assertEqual(second.logo_url, '')


class HealthCheckerTests(TestCase):
    def test_head_ok_and_get_fallback_and_html_rejection(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == '/head-ok.m3u8':
                return httpx.Response(
                    200,
                    headers={'content-type': 'application/vnd.apple.mpegurl'},
                )
            if request.url.path == '/fallback.m3u8':
                if request.method == 'HEAD':
                    return httpx.Response(405)
                return httpx.Response(
                    200,
                    headers={'content-type': 'application/x-mpegurl'},
                    content=b'#EXTM3U\n#EXT-X-VERSION:3\n',
                )
            if request.url.path == '/html-error.m3u8':
                return httpx.Response(
                    200,
                    headers={'content-type': 'text/html; charset=utf-8'},
                    content=b'<!DOCTYPE html><html><body>Blocked</body></html>',
                )
            if request.url.path == '/not-found.m3u8':
                return httpx.Response(404)
            raise httpx.ConnectTimeout('timed out', request=request)

        transport = httpx.MockTransport(handler)

        async def run_checks():
            async with httpx.AsyncClient(transport=transport) as client:
                ok_res = await check_single_stream(
                    client, 'https://example.com/head-ok.m3u8'
                )
                fb_res = await check_single_stream(
                    client, 'https://example.com/fallback.m3u8'
                )
                html_res = await check_single_stream(
                    client, 'https://example.com/html-error.m3u8'
                )
                err_res = await check_single_stream(
                    client, 'https://example.com/not-found.m3u8'
                )
                timeout_res = await check_single_stream(
                    client, 'https://example.com/timeout.m3u8'
                )
                return ok_res, fb_res, html_res, err_res, timeout_res

        ok_res, fb_res, html_res, err_res, timeout_res = asyncio.run(run_checks())
        self.assertTrue(ok_res.is_online)
        self.assertEqual(ok_res.status_code, 200)
        self.assertTrue(fb_res.is_online)
        self.assertFalse(html_res.is_online)
        self.assertFalse(err_res.is_online)
        self.assertEqual(err_res.status_code, 404)
        self.assertFalse(timeout_res.is_online)

    def test_empty_batch_returns_empty_dict(self):
        result = asyncio.run(check_streams_batch([]))
        self.assertEqual(result, {})


class SyncServiceTests(TestCase):
    def test_upsert_and_report_count_reset_on_healthy_recheck(self):
        parsed = parse_m3u(
            '#EXTINF:-1 group-title="News",Alpha TV\nhttps://example.com/alpha.m3u8\n'
        )
        created, updated, online, offline = upsert_parsed_channels(
            parsed, skip_health_check=True
        )
        self.assertEqual((created, updated, online, offline), (1, 0, 1, 0))

        channel = Channel.objects.get(stream_url='https://example.com/alpha.m3u8')
        channel.is_online = False
        channel.report_count = 3
        channel.save()

        mock_results = {
            channel.stream_url: type(
                'Res',
                (),
                {'is_online': True, 'status_code': 200},
            )()
        }
        with patch(
            'channels.services.sync_service.check_streams_batch',
            return_value=mock_results,
        ):
            summary = recheck_existing_channels()

        channel.refresh_from_db()
        self.assertEqual(summary.online_channels, 1)
        self.assertTrue(channel.is_online)
        self.assertEqual(channel.report_count, 0)

    def test_sync_streams_command_with_custom_url(self):
        sample_m3u = (
            '#EXTINF:-1 tvg-country="GB" group-title="Sports",UK Sports\n'
            'https://example.com/sports.m3u8\n'
        )
        with patch(
            'channels.services.sync_service.fetch_m3u_text',
            return_value=sample_m3u,
        ):
            call_command(
                'sync_streams',
                '--url',
                'https://example.com/playlist.m3u',
                '--skip-health-check',
            )

        self.assertEqual(Channel.objects.count(), 1)
        ch = Channel.objects.first()
        self.assertEqual(ch.name, 'UK Sports')
        self.assertEqual(ch.country, 'GB')
        self.assertEqual(ch.category.slug, 'sports')


class ChannelApiTests(APITestCase):
    def setUp(self):
        cache.clear()
        self.news = Category.objects.create(name='News', slug='news', display_order=1)
        self.sports = Category.objects.create(
            name='Sports', slug='sports', display_order=2
        )
        self.empty_cat = Category.objects.create(
            name='Empty', slug='empty', display_order=3
        )
        self.source = PlaylistSource.objects.create(
            name='News',
            slug='news-src',
            url='https://example.com/news.m3u',
        )

        self.ch_news_us = Channel.objects.create(
            name='US World News',
            stream_url='https://example.com/us-news.m3u8',
            logo_url='https://example.com/us.png',
            category=self.news,
            source=self.source,
            country='US',
            language='English',
            http_headers={'User-Agent': 'TestAgent'},
            is_online=True,
        )
        self.ch_sports_gb = Channel.objects.create(
            name='Premier Sports Live',
            stream_url='https://example.com/gb-sports.m3u8',
            category=self.sports,
            country='GB',
            language='English',
            is_online=True,
        )
        self.ch_offline = Channel.objects.create(
            name='Dead Channel',
            stream_url='https://example.com/dead.m3u8',
            category=self.news,
            country='FR',
            is_online=False,
        )

    def tearDown(self):
        cache.clear()

    def test_health_endpoint(self):
        response = self.client.get(reverse('api-health'))
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data['status'], 'ok')
        self.assertEqual(response.data['online_channels'], 2)

    def test_categories_excludes_empty_by_default(self):
        response = self.client.get(reverse('category-list'))
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        slugs = [item['slug'] for item in response.data]
        self.assertEqual(slugs, ['news', 'sports'])
        self.assertEqual(response.data[0]['online_channel_count'], 1)

        all_resp = self.client.get(reverse('category-list'), {'include_empty': 'true'})
        self.assertEqual(len(all_resp.data), 3)

    def test_countries_endpoint_returns_online_distinct_countries(self):
        response = self.client.get(reverse('country-list'))
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data['countries'], ['GB', 'US'])

    def test_channels_filtering_search_and_ids(self):
        resp_all = self.client.get(reverse('channel-list'))
        self.assertEqual(resp_all.status_code, status.HTTP_200_OK)
        self.assertEqual(resp_all.data['count'], 2)

        resp_cat = self.client.get(reverse('channel-list'), {'category': 'sports'})
        self.assertEqual(resp_cat.data['count'], 1)
        self.assertEqual(resp_cat.data['results'][0]['id'], self.ch_sports_gb.id)

        resp_country = self.client.get(reverse('channel-list'), {'country': 'us'})
        self.assertEqual(resp_country.data['count'], 1)
        self.assertEqual(resp_country.data['results'][0]['id'], self.ch_news_us.id)

        resp_search = self.client.get(reverse('channel-list'), {'search': 'Premier'})
        self.assertEqual(resp_search.data['count'], 1)
        self.assertEqual(resp_search.data['results'][0]['id'], self.ch_sports_gb.id)

        resp_ids = self.client.get(
            reverse('channel-list'),
            {'ids': f'{self.ch_news_us.id},{self.ch_offline.id}'},
        )
        self.assertEqual(resp_ids.data['count'], 2)

    def test_channel_detail(self):
        response = self.client.get(
            reverse('channel-detail', kwargs={'pk': self.ch_news_us.id})
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data['http_headers'], {'User-Agent': 'TestAgent'})

    @override_settings(STREAM_REPORT_THRESHOLD=1)
    def test_report_channel_marks_offline_at_threshold_one(self):
        url = reverse('channel-report', kwargs={'pk': self.ch_news_us.id})
        response = self.client.post(
            url,
            {'reason': 'offline', 'details': '404 from CDN'},
            format='json',
        )
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertFalse(response.data['is_online'])
        self.assertEqual(response.data['report_count'], 1)
        self.assertEqual(StreamReport.objects.filter(channel=self.ch_news_us).count(), 1)

    @override_settings(STREAM_REPORT_THRESHOLD=2)
    def test_report_channel_respects_higher_threshold(self):
        url = reverse('channel-report', kwargs={'pk': self.ch_sports_gb.id})
        first = self.client.post(url, {}, format='json')
        self.assertEqual(first.status_code, status.HTTP_200_OK)
        self.assertTrue(first.data['is_online'])
        self.assertEqual(first.data['report_count'], 1)

        second = self.client.post(url, {'reason': 'buffering'}, format='json')
        self.assertEqual(second.status_code, status.HTTP_200_OK)
        self.assertFalse(second.data['is_online'])
        self.assertEqual(second.data['report_count'], 2)

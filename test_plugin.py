"""Run: python3 -B -m unittest test_plugin (from this folder)."""
import json
import os
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

import plugin as p


def row(name, priority=50):
    return {"provider_name": name, "display_priorities": {"US": priority}}


class Services(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.plugin = p.Plugin()
        self.plugin.state.dir = folder.name
        self.path = os.path.join(folder.name, p.Plugin.SERVICE_CACHE)

    def names(self, rows):
        return self.plugin._service_names(rows, "US")

    def test_one_name_per_service_most_popular_first(self):
        rows = [row("Tubi TV", 9), row("Netflix", 1), row("Netflix Standard with Ads", 4), row("Paramount+ Amazon Channel", 3)]
        self.assertEqual(self.names(rows), ["Netflix", "Paramount+", "Tubi"])

    def test_spelling_variants_merge(self):
        self.assertEqual(self.names([row("BroadwayHD", 1), row("Broadway HD", 2)]), ["BroadwayHD"])

    def test_stores_and_bundles_are_left_out(self):
        rows = [row("Amazon Video"), row("Apple TV Store"), row("Google Play Movies"), row("fuboTV"), row("Hoopla")]
        self.assertEqual(self.names(rows), ["Hoopla"])

    def test_priority_is_per_region(self):
        rows = [{"provider_name": "Hoopla", "display_priorities": {"US": 2, "MX": 90}},
                {"provider_name": "Kanopy", "display_priorities": {"US": 80, "MX": 1}}]
        self.assertEqual(self.plugin._service_names(rows, "MX"), ["Kanopy", "Hoopla"])

    def test_fetched_once_per_region(self):
        with mock.patch.object(p.Plugin, "_fetch_services", return_value=[row("Hoopla")]) as fetch:
            for _ in range(2):
                self.assertEqual(self.plugin._region_services({"tmdb_api_key": "k", "platform_region": "us"}), ["Hoopla"])
            self.assertEqual(fetch.call_count, 1)
            self.plugin._region_services({"tmdb_api_key": "k", "platform_region": "CA"})
            self.assertEqual(fetch.call_count, 2)

    def test_overlapping_loads_both_get_the_list(self):
        barrier = threading.Barrier(4)

        def fetch(_key, _region):
            barrier.wait(5)
            return [row("Hoopla")]

        results = []
        with mock.patch.object(p.Plugin, "_fetch_services", side_effect=fetch):
            threads = [threading.Thread(target=lambda: results.append(self.plugin._region_services({"tmdb_api_key": "k"})))
                       for _ in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        self.assertEqual(results, [["Hoopla"]] * 4)
        self.assertEqual(os.listdir(os.path.dirname(self.path)), [p.Plugin.SERVICE_CACHE])

    def test_old_list_is_refreshed(self):
        with open(self.path, "w") as f:
            json.dump({"US": {"at": time.time() - p.Plugin.SERVICE_TTL - 1, "names": ["Old"]}}, f)
        with mock.patch.object(p.Plugin, "_fetch_services", return_value=[row("Hoopla")]):
            self.assertEqual(self.plugin._region_services({"tmdb_api_key": "k"}), ["Hoopla"])

    def test_failure_keeps_the_last_list_and_hides_the_key(self):
        with open(self.path, "w") as f:
            json.dump({"US": {"at": 0, "names": ["Old"]}}, f)
        error = RuntimeError("https://x?api_key=secret")
        with mock.patch.object(p.Plugin, "_fetch_services", side_effect=error):
            with self.assertLogs(p.LOGGER_NAME, "WARNING") as logs:
                self.assertEqual(self.plugin._region_services({"tmdb_api_key": "k"}), ["Old"])
        self.assertNotIn("secret", "".join(logs.output))

    def test_no_key_never_calls_tmdb(self):
        with mock.patch.object(p.Plugin, "_fetch_services") as fetch:
            self.assertEqual(self.plugin._region_services({}), [])
        fetch.assert_not_called()

    def fields(self, settings):
        with mock.patch.object(p.Plugin, "_saved_settings", return_value=settings), \
                mock.patch.object(p.Plugin, "_fetch_services", return_value=[row("Hoopla", 1)]):
            return {f["id"]: f for f in self.plugin.fields}

    def test_defaults_are_always_offered(self):
        field = self.fields({"tmdb_api_key": "k"})["platform_order"]
        values = [o["value"] for o in field["options"]]
        self.assertEqual(values[0], "Hoopla")
        self.assertTrue(set(field["default"]) <= set(values))

    def test_saved_services_stay_offered(self):
        field = self.fields({"platform_order": ["Gone", "Netflix"]})["platform_order"]
        self.assertIn("Gone", [o["value"] for o in field["options"]])

    def test_saved_language_and_region_stay_offered(self):
        fields = self.fields({"language": "xx-XX", "platform_region": "ZZ"})
        self.assertEqual(fields["language"]["options"][-1]["value"], "xx-XX")
        self.assertEqual(fields["platform_region"]["options"][-1]["value"], "ZZ")

    def test_lists_failing_keeps_the_plugin_loading(self):
        with mock.patch.object(p.Plugin, "_saved_settings", side_effect=RuntimeError):
            fields = {f["id"]: f for f in self.plugin.fields}
        self.assertEqual(len(fields["platform_order"]["options"]), len(fields["platform_order"]["default"]))


class Picking(unittest.TestCase):
    ORDER = ["Netflix", "Tubi", "Hulu", "Starz"]

    def pick(self, flatrate=(), free=(), networks=(), order=None):
        return p.Plugin()._pick_platform(list(networks), list(flatrate), order or self.ORDER, list(free))

    def test_unselected_services_never_win(self):
        self.assertEqual(self.pick(["Kanopy"], ["Plex"]), "")
        self.assertEqual(self.pick(["Netflix"], order=["Hulu"]), "")

    def test_first_selected_wins(self):
        self.assertEqual(self.pick(["Hulu", "Netflix"]), "Netflix")
        self.assertEqual(self.pick(["Netflix", "Hulu"], order=["Hulu", "Netflix"]), "Hulu")

    def test_free_services_follow_the_order_too(self):
        self.assertEqual(self.pick(["Hulu"], ["Tubi TV"]), "Tubi")
        self.assertEqual(self.pick(["Netflix"], ["Tubi TV"], order=["Tubi", "Netflix"]), "Tubi")

    def test_extra_can_beat_a_named_service(self):
        self.assertEqual(self.pick(["Netflix", "Hoopla"], order=["Hoopla", "Netflix"]), "Hoopla")

    def test_spelling_variants_match(self):
        self.assertEqual(self.pick(["Broadway HD"], order=["BroadwayHD"]), "BroadwayHD")

    def test_resold_channels_count_as_the_brand(self):
        self.assertEqual(self.pick(["Starz Amazon Channel"]), "Starz")

    def test_original_network_decides_first(self):
        self.assertEqual(self.pick(["Netflix"], networks=["Hulu"]), "Hulu")

    def test_last_resort_only_without_another(self):
        self.assertEqual(self.pick(["Starz", "Hulu"], order=["Starz", "Hulu"]), "Hulu")
        self.assertEqual(self.pick(["Starz"]), "Starz")


class CategoryMap(unittest.TestCase):
    def setUp(self):
        self.plugin = p.Plugin()
        self.rules, self.errors = self.plugin._parse_groups(self.plugin._category_map())

    def source(self, name, kind="movie", keep=("Uncategorized", "In Theaters", "Netflix")):
        return self.plugin._source_group(name, self.rules[kind], set(keep))

    def test_map_parses(self):
        self.assertEqual(self.errors, [])
        self.assertTrue(self.rules["movie"] and self.rules["series"])

    def test_provider_categories_keep_their_service(self):
        self.assertEqual(self.source("NETFLIX MOVIES 2024"), "Netflix")
        self.assertEqual(self.source("NETFLIX KIDS"), "Netflix Kids")

    def test_kids_stay_recognisable(self):
        self.assertIn("kids", self.source("EN - KIDS").casefold())

    def test_unknown_category_is_sorted_too(self):
        self.assertEqual(self.source("BRAND NEW PROVIDER CATEGORY"), p.Plugin.CATCH_ALL)

    def test_fallback_and_selected_categories_stay(self):
        for name in ("Uncategorized", "In Theaters", "Netflix"):
            self.assertIsNone(self.source(name))

    def test_catch_all_is_never_a_service(self):
        self.assertIsNone(p.Plugin._platform_name(p.Plugin.CATCH_ALL, ["Netflix"]))

    def test_removed_settings_are_gone(self):
        ids = {f["id"] for f in p._MANIFEST["fields"]}
        self.assertFalse(ids & {"category_groups", "sort_by_platform", "extra_service_min_titles"})


class RentBuy(unittest.TestCase):
    def test_setting_is_on_by_default(self):
        self.assertEqual(p.Plugin._default("rent_buy_group"), "Rent/Buy")

    def test_store_listings_never_pick_a_service(self):
        self.assertEqual(p.Plugin()._pick_platform([], [], ["Prime Video"], []), "")

    def test_a_teen_rating_without_a_kids_genre_is_not_for_kids(self):
        mature = p.Plugin._is_mature
        tv = lambda *r, genres=(): {"genres": [{"id": g} for g in genres],  # noqa: E731
                                    "content_ratings": {"results": [{"iso_3166_1": "US", "rating": x} for x in r]}}
        self.assertTrue(mature("series", tv("TV-14", genres=[16])))
        self.assertFalse(mature("series", tv("TV-14", genres=[10762])))
        self.assertFalse(mature("series", tv("TV-Y7")))
        self.assertFalse(mature("series", tv()))
        movie = {"genres": [], "release_dates": {"results": [
            {"iso_3166_1": "US", "release_dates": [{"certification": "R"}, {"certification": ""}]},
            {"iso_3166_1": "DE", "release_dates": [{"certification": "PG"}]}]}}
        self.assertTrue(mature("movie", movie))

    def test_teen_ratings_in_three_countries_outweigh_a_family_label(self):
        mature = p.Plugin._is_mature
        rated = lambda *r: {"genres": [{"id": 10751}], "content_ratings": {"results": [  # noqa: E731
            {"iso_3166_1": c, "rating": x} for c, x in r]}}
        self.assertTrue(mature("series", rated(("US", "TV-PG"), ("GB", "12"), ("DE", "12"), ("FR", "12"))))
        self.assertFalse(mature("series", rated(("US", "TV-PG"), ("GB", "12"), ("DE", "12"), ("FR", "0"))))

    def test_provider_prefix_and_tags_come_off_a_name(self):
        strip = p.Plugin._strip_provider_tags
        self.assertEqual(strip("NF - Movie Title: Part One (Movie Version)  (2022)"),
                         ("Movie Title: Part One (Movie Version)", 2022))
        self.assertEqual(strip("4K-AMZ - Movie Title 2: Subtitle (2024)"), ("Movie Title 2: Subtitle", 2024))
        self.assertEqual(strip("D+ - Show Title(s) (US)"), ("Show Title(s)", None))
        self.assertEqual(strip("AMZ - Show Title (2024) (DE)"), ("Show Title", 2024))

    def test_a_name_with_no_known_prefix_is_left_alone(self):
        strip = p.Plugin._strip_provider_tags
        self.assertIsNone(strip("Artist - Concert Name"))
        self.assertIsNone(strip("Movie Title: Part One"))

    def test_same_title_key_ignores_tags_punctuation_and_accents(self):
        key = p.Plugin._same_title_key
        self.assertEqual(key("Movie Title 2 Subtitle"), key("Movie Title 2: Subtitle 4k"))
        self.assertEqual(key("Movie: Title"), key("Móvie: Title [NF]"))
        self.assertNotEqual(key("Movie Title"), key("Movie Title 2"))
        self.assertEqual(key("Móvie Title: Part One"), key("Movie Title: Part One (Movie Version)"))

    def test_runtimes_far_apart_mean_different_films(self):
        same = p.Plugin._same_length
        film = lambda secs: mock.Mock(duration_secs=secs)  # noqa: E731
        self.assertFalse(same(film(5400), film(7200)))
        self.assertTrue(same(film(5400), film(5500)))
        self.assertTrue(same(film(None), film(7200)))

    def test_a_finished_scan_ends_the_wait_at_once(self):
        relation = mock.Mock()
        relation.objects.filter.return_value.exists.return_value = True
        models = mock.Mock(M3UMovieRelation=relation, M3USeriesRelation=relation)
        plugin = p.Plugin()
        with mock.patch.dict("sys.modules", {"apps.vod.models": models, "apps.vod": mock.Mock(), "apps": mock.Mock()}), \
                mock.patch.object(p, "_aware", lambda t: t), mock.patch.object(plugin, "_vod_scan_running", return_value=False), \
                mock.patch.object(p.time, "sleep", side_effect=AssertionError("waited")):
            plugin.state = mock.Mock()
            plugin.state.has.return_value = False
            account = mock.Mock(id=1)
            account.name = "Provider"
            self.assertTrue(plugin._wait_for_vod_scan(account, time.time(), mock.Mock(), time.time() - 900))

    def test_a_title_search_needs_one_exact_match(self):
        find = p.Plugin._find_title
        one = [{"id": 7, "title": "Word Play"}, {"id": 8, "title": "Wordplay: Part 2"}]
        two = [{"id": 7, "title": "Home"}, {"id": 8, "title": "Home"}]
        with mock.patch.object(p.Plugin, "_tmdb_search", return_value=one):
            self.assertEqual(find(None, "k", "movie", "Wordplay", 2023, "en-US", None), ["7", "Word Play"])
        with mock.patch.object(p.Plugin, "_tmdb_search", return_value=two):
            self.assertIsNone(find(None, "k", "movie", "Home", 2020, "en-US", None))

    def test_a_match_of_the_other_type_gives_the_name_but_no_id(self):
        answers = [[], [{"id": 12345, "name": "Móvie Title: Part One"}]]
        with mock.patch.object(p.Plugin, "_tmdb_search", side_effect=answers) as search:
            found = p.Plugin._find_title(None, "k", "movie", "Movie Title Part One (Movie Version)", 2022, "en-US", None)
        self.assertEqual(found, [None, "Móvie Title: Part One"])
        self.assertEqual(search.call_args_list[0].args[3], "Movie Title Part One")

    def test_free_with_ads_on_prime_video_beats_the_order(self):
        free = ["Amazon Prime Video Free with Ads", "Tubi TV"]
        order = ["Netflix", "Prime Video", "Tubi"]
        self.assertEqual(p.Plugin()._pick_platform([], ["Netflix", "Amazon Prime Video"], order, free), "Prime Video")

    def test_the_prime_ad_plan_and_other_free_services_keep_the_order(self):
        order = ["Netflix", "Prime Video", "Tubi"]
        plugin = p.Plugin()
        self.assertEqual(plugin._pick_platform([], ["Netflix", "Amazon Prime Video with Ads"], order, []), "Netflix")
        self.assertEqual(plugin._pick_platform([], ["Netflix"], order, ["Tubi TV"]), "Netflix")

    def test_free_prime_needs_prime_selected_and_loses_to_the_network(self):
        free = ["Amazon Prime Video Free with Ads"]
        self.assertEqual(p.Plugin()._pick_platform([], ["Netflix"], ["Netflix"], free), "Netflix")
        self.assertEqual(p.Plugin()._pick_platform(["Netflix"], [], ["Prime Video", "Netflix"], free), "Netflix")

    def test_only_store_listings_count(self):
        only = p.Plugin._store_only
        self.assertTrue(only(["", 0, [], [], [], ["Amazon Video"]]))
        self.assertFalse(only(["", 0, [], ["Hoopla"], [], ["Amazon Video"]]))
        self.assertFalse(only(["", 0, [], [], ["Tubi TV"], ["Amazon Video"]]))
        self.assertFalse(only(["", 0, [], [], [], []]))
        self.assertFalse(only(["", 0, [], [], []]))
        self.assertFalse(only(None))

    def test_watch_returns_rent_and_buy(self):
        reply = mock.Mock(status_code=200)
        reply.json.return_value = {"watch/providers": {"results": {"US": {
            "rent": [{"provider_name": "Amazon Video"}], "buy": [{"provider_name": "Amazon Video"}, {"provider_name": "Fandango At Home"}]}}}}
        session = mock.Mock()
        session.get.return_value = reply
        res = p.Plugin._watch(session, "k", "movie", 1, "US", mock.Mock())
        self.assertEqual(res, ([], [], [], ["Amazon Video", "Fandango At Home"]))


class Language(unittest.TestCase):
    def verdict(self, info, keep_anime=True):
        return p.Plugin._language_verdict(info, "en", keep_anime)

    def test_original_or_spoken_english_stays(self):
        self.assertEqual(self.verdict(["en", [], False, False]), "keep")
        self.assertEqual(self.verdict(["de", ["de", "en"], False, False]), "keep")
        self.assertEqual(self.verdict(["ko", ["en", "ko"], False, False]), "keep")  # a foreign title with English audio

    def test_other_languages_go(self):
        self.assertEqual(self.verdict(["fr", ["fr"], False, False]), "remove")

    def test_unknown_always_stays(self):
        for info in (None, ["", [], False, False], ["xx", [], False, False]):
            self.assertEqual(self.verdict(info), "unknown")

    def test_anime_stays_when_asked(self):
        self.assertEqual(self.verdict(["ja", ["ja"], True, False]), "anime")
        self.assertEqual(self.verdict(["zh", ["zh"], True, True]), "anime")
        self.assertEqual(self.verdict(["ja", ["ja"], True, False], keep_anime=False), "remove")

    def test_japanese_live_action_is_not_anime(self):
        self.assertEqual(self.verdict(["ja", ["ja"], False, False]), "remove")

    def test_korean_animation_off_crunchyroll_goes(self):
        self.assertEqual(self.verdict(["ko", ["ko"], True, False]), "remove")

    def test_anime_categories_match(self):
        for name in ("EN - MANGA/ANIME", "|EN| ANIME", "NETFLIX ANIMI", "CRUNCHYROLL 4K", "Crunchyroll", "Anime & Animation"):
            self.assertTrue(p.Plugin._ANIME_CATEGORY.search(name), name)
        for name in ("DREAMWORKS ANIMATION", "Netflix", "|EN| CLASSIC CARTOONS"):
            self.assertFalse(p.Plugin._ANIME_CATEGORY.search(name), name)

    def test_filter_is_off_by_default(self):
        self.assertIs(p.Plugin._default("language_filter"), False)

    def test_language_info_reads_any_region(self):
        reply = mock.Mock(status_code=200)
        reply.json.return_value = {"original_language": "ja", "spoken_languages": [{"iso_639_1": "ja"}], "genres": [{"id": 16}],
                                   "watch/providers": {"results": {"JP": {"link": "x", "flatrate": [{"provider_name": "Crunchyroll"}]}}}}
        session = mock.Mock()
        session.get.return_value = reply
        self.assertEqual(p.Plugin._language_info(session, "k", "tv", 1, mock.Mock()), ["ja", ["ja"], True, True])

    def test_missing_title_is_unknown(self):
        session = mock.Mock()
        session.get.return_value = mock.Mock(status_code=404)
        info = p.Plugin._language_info(session, "k", "movie", "/1", mock.Mock())
        self.assertEqual(self.verdict(info), "unknown")
        self.assertTrue(session.get.call_args[0][0].endswith("/movie/1"))

    def test_preview_button_needs_no_switch_but_remove_does(self):
        plug = p.Plugin()
        with tempfile.TemporaryDirectory() as folder:
            plug.state.dir = folder
            plug.state.status_path = os.path.join(folder, "status.json")
            with mock.patch.object(p.Plugin, "_language_filter") as run, mock.patch.object(p, "_release_db_connections"):
                out = plug.run("language_remove", {}, {"settings": {"dry_run": False}})
                self.assertEqual(out["status"], "error")
                run.assert_not_called()
                plug.run("language_preview", {}, {"settings": {"language_filter": True, "dry_run": False}})
                run.assert_called_once_with({"language_filter": True, "dry_run": False})


class EnglishTag(unittest.TestCase):
    def test_provider_english_labels_match(self):
        for name in ("EN - Movie Title (2026) (FR)", "EN| Movie Title", "EN|Title", "EN: Title", "[EN] Title",
                     "|EN| Title", "EN-TOP - Title", "Movie Title (ENG - ITA) (2026)", "Title (ENG DUB MULTI SUB)",
                     "Title (DUAL ENG-FR)", "Title [ENG/FR]", "EN - Movie Title (2015) (FRENCH ENG-SUB)"):
            self.assertTrue(p._english_tagged(name), name)

    def test_no_false_hits(self):
        for name in ("En Title (2020)", "Open Title", "Seven Title", "ENDLESS TITLE", "Engine Title", "Golden Title - EN", "NF - Title (2024)",
                     "Title (FRENCH ENG-SUB)", "Title [EN Subs]", "Title (HINDI-SUB-ENG)", "Title (FR)", "", None,
                     "Movie Title [MULTI-SUB]", "ENGLAND - Title", "Title (Eng)"):
            self.assertFalse(p._english_tagged(name), name)

    def test_tagged_stream_is_not_skipped_by_the_scan(self):
        skips = {"rule": ["en", True], "movie": {"1:5": ["EN - Foreign Film", 0], "1:6": ["NF - Foreign Film", 0]}, "series": {}}
        rel_model = mock.Mock()
        rel_model.objects.filter.return_value.select_related.return_value = []
        vm = types.SimpleNamespace(Movie=mock.Mock(_meta=mock.Mock(get_field=lambda n: mock.Mock(max_length=255))),
                                   M3UMovieRelation=rel_model)
        apps = types.SimpleNamespace(vod=types.SimpleNamespace(models=vm))
        batch = [{"stream_id": 5, "name": "EN - Foreign Film"}, {"stream_id": 6, "name": "NF - Foreign Film"}]
        with mock.patch.dict("sys.modules", {"apps": apps, "apps.vod": apps.vod, "apps.vod.models": vm}), \
                mock.patch.object(p, "_plugin_config", return_value=(True, {"language_filter": True, "language": "en-US"})), \
                mock.patch.object(p, "_language_skips", return_value=skips):
            kept = p._prepare_batch("movie", types.SimpleNamespace(id=1), batch)
        self.assertEqual([d["stream_id"] for d in kept], [5])


class OrderSetting(unittest.TestCase):
    def test_default_order_is_unchanged(self):
        field = next(f for f in p._MANIFEST["fields"] if f["id"] == "platform_order")
        old = "Netflix, Disney+, Prime Video, HBO Max, Hulu, Apple TV+, Paramount+, Peacock, Discovery+, Starz, AMC+, MGM+"
        self.assertEqual(field["default"], p._service_list(old))

    def test_text_and_lists_read_alike(self):
        self.assertEqual(p._service_list("A, B,,"), ["A", "B"])
        self.assertEqual(p._service_list([" A ", "B"]), ["A", "B"])
        self.assertEqual(p._service_list(None), [])



class PageScript(unittest.TestCase):
    def test_goes_at_the_end_of_the_body(self):
        html = p.add_page_script("<html><body><div></div></body></html>", "go();")
        self.assertEqual(html, "<html><body><div></div><script>go();</script></body></html>")

    def test_script_cannot_close_its_own_tag(self):
        self.assertNotIn("</script>x", p.add_page_script("<body></body>", "a('</script>x');"))

    def test_page_without_a_body_is_left_alone(self):
        self.assertEqual(p.add_page_script("<p></p>", "go();"), "<p></p>")

    def test_failure_leaves_the_page_alone(self):
        response = mock.Mock(content=b"<body></body>")
        with mock.patch.object(p, "_page_script_on", side_effect=RuntimeError):
            p._add_to_page(response)
        self.assertEqual(response.content, b"<body></body>")

    def test_off_leaves_the_page_alone(self):
        response = mock.Mock(content=b"<body></body>")
        with mock.patch.object(p, "_page_script_on", return_value=False):
            p._add_to_page(response)
        self.assertEqual(response.content, b"<body></body>")

    def test_on_adds_the_shipped_script(self):
        response = mock.Mock(content=b"<body></body>")
        with mock.patch.object(p, "_page_script_on", return_value=True):
            p._add_to_page(response)
        self.assertIn(b"cleanTitlesDrag", response.content)

    def test_opening_the_list_waits_for_react(self):
        with open(p.PAGE_SCRIPT, encoding="utf-8") as handle:
            script = handle.read()
        self.assertLess(script.index("setTimeout(() => {\n      if (!isOpen(input)) input.click();"), script.index("Enter picks the first"))

    def test_empty_backspace_stays_away_from_mantine(self):
        with open(p.PAGE_SCRIPT, encoding="utf-8") as handle:
            self.assertIn("event.key === 'Backspace' && !input.value", handle.read())

    def test_script_labels_match_the_field(self):
        label = next(f["label"] for f in p._MANIFEST["fields"] if f["id"] == "platform_order")
        with open(p.PAGE_SCRIPT, encoding="utf-8") as handle:
            self.assertIn(label, handle.read())


def temp_state(folder):
    state = p._State.__new__(p._State)
    state.dir = folder
    state.status_path = os.path.join(folder, "status.json")
    state.stop_path = os.path.join(folder, "stop")
    state.recheck_path = os.path.join(folder, "recheck")
    return state


def fake_django():
    db = mock.MagicMock()
    db.IntegrityError = type("IntegrityError", (Exception,), {})
    db.connection.in_atomic_block = True  # _release_db_connections leaves it alone
    return {"django.db": db, "django": mock.MagicMock(db=db)}


class FindIds(unittest.TestCase):
    def test_search_name_takes_off_prefix_tags_and_year(self):
        name = p.Plugin._search_name
        self.assertEqual(name("EN| Movie Title"), ("Movie Title", None))
        self.assertEqual(name("Second Movie: Subtitle [MULTI-SUB]"), ("Second Movie: Subtitle", None))
        self.assertEqual(name("EN| Third Movie: A Long Journey - 2020"), ("Third Movie: A Long Journey", 2020))
        self.assertEqual(name("EN| Fourth Movie - 2025 [4K]"), ("Fourth Movie", 2025))
        self.assertEqual(name("Fifth Movie  [MULTI-SUB]"), ("Fifth Movie", None))
        self.assertEqual(name("EN - Show Title (2021) (US)"), ("Show Title", 2021))
        self.assertEqual(name("NF|Title"), ("Title", None))

    def test_search_name_keeps_titles_that_are_numbers_or_dashes(self):
        name = p.Plugin._search_name
        self.assertEqual(name("EN| 2075"), ("2075", None))
        self.assertEqual(name("Hero-Man: Way Home"), ("Hero-Man: Way Home", None))
        self.assertEqual(name("Boxer - Part Two"), ("Boxer - Part Two", None))
        self.assertIsNone(name("[MULTI-SUB]"))

    def find(self, pages, year):
        with mock.patch.object(p.Plugin, "_tmdb_search_page", side_effect=pages) as search:
            return p.Plugin._find_id(None, "k", "movie", "Movie Title", year, "en-US", None), search

    def test_one_exact_match_gives_the_id(self):
        page = ([{"id": 5, "title": "Movie Title", "release_date": "2020-01-02", "poster_path": "/a.jpg"},
                 {"id": 6, "title": "Movie Title 2"}], 1)
        found, _ = self.find([page], 2020)
        self.assertEqual(found, ["5", "Movie Title", 2020, "/a.jpg"])

    def test_none_or_several_matches_are_skipped(self):
        self.assertIsNone(self.find([([{"id": 6, "title": "Movie Title 2"}], 1)], 2020)[0])
        self.assertIsNone(self.find([([], 0)], 2020)[0])
        two = ([{"id": 5, "title": "Movie Title"}, {"id": 7, "original_title": "Movie Title"}], 1)
        self.assertIsNone(self.find([two], None)[0])

    def test_no_year_reads_a_second_page_before_trusting_one_match(self):
        first = ([{"id": 5, "title": "Movie Title"}] + [{"id": 100 + i, "title": f"Other {i}"} for i in range(19)], 3)
        second = ([{"id": 9, "title": "Movie: Title"}], 3)
        found, search = self.find([first, second], None)
        self.assertIsNone(found)
        self.assertEqual(search.call_args_list[1].kwargs.get("page"), 2)
        found, search = self.find([first, ([], 3)], None)
        self.assertEqual(found[0], "5")
        found, search = self.find([first], 2020)  # with a year one page is enough
        self.assertEqual(search.call_count, 1)

    def test_misses_are_searched_again_after_a_month_matches_never(self):
        plugin, now = p.Plugin(), time.time()
        self.assertTrue(plugin._id_fresh([["1", "T", 2020, None], now - 365 * 86400], now))
        self.assertTrue(plugin._id_fresh([None, now - 86400], now))
        self.assertFalse(plugin._id_fresh([None, now - 31 * 86400], now))
        self.assertFalse(plugin._id_fresh(None, now))

    def test_errors_never_show_the_key(self):
        exc = Exception("401 for url https://api.themoviedb.org/3/search/movie?api_key=SECRETKEY")
        exc.response = mock.Mock(status_code=500)
        self.assertNotIn("SECRETKEY", p.Plugin._safe_error(exc))
        self.assertIn("500", p.Plugin._safe_error(exc))

    def run_find(self, folder, cands, answers, sample=False, dry=False, stop_after=None, known=None):
        plugin = p.Plugin()
        plugin.state = temp_state(folder)
        calls = []

        def find_id(_session, _key, ctype, title, year, _lang, _lim):
            calls.append((ctype, title, year))
            if stop_after and len(calls) >= stop_after:
                plugin.state.flag(plugin.state.stop_path, True)
            return answers.get(title)

        saved = []
        settings = {"tmdb_api_key": "k", "dry_run": dry, "requests_per_second": 1000}
        with mock.patch.dict("sys.modules", fake_django()), \
                mock.patch.object(plugin, "_id_candidates", return_value=cands), \
                mock.patch.object(plugin, "_known_ids", return_value=known or {}), \
                mock.patch.object(p.Plugin, "_find_id", side_effect=find_id), \
                mock.patch.object(plugin, "_save_found_id", side_effect=lambda c, pk, t, st: saved.append((pk, t))), \
                mock.patch.object(p.time, "sleep"):
            result = plugin._find_ids(settings, sample=sample, notify=False)
        return result, calls, saved, plugin

    CANDS = [("movie", 1, "Movie Title", None, "", "", "EN| Movie Title"),
             ("movie", 2, "Movie Title", None, "", "", "Movie Title [MULTI-SUB]"),
             ("series", 3, "Series Title", 2020, "", "", "EN| Series Title")]

    def test_a_run_saves_matches_and_caches_misses(self):
        with tempfile.TemporaryDirectory() as folder:
            answers = {"Movie Title": ["5", "Movie Title", 2020, None]}
            result, calls, saved, plugin = self.run_find(folder, self.CANDS, answers)
            self.assertEqual(len(calls), 2)  # one search per name, not per title
            self.assertEqual(sorted(saved), [(1, "5"), (2, "5")])
            st = plugin.state.read()
            self.assertEqual((st["found"], st["no_match"], st["running"]), (2, 1, False))
            with open(os.path.join(folder, p.Plugin.ID_CACHE), encoding="utf-8") as f:
                self.assertEqual(len(json.load(f)), 2)
            _r, calls, saved, _p = self.run_find(folder, self.CANDS, answers)
            self.assertEqual(calls, [])  # all from the cache, the miss included
            self.assertEqual(len(saved), 2)

    def test_a_name_known_from_a_title_with_an_id_skips_tmdb(self):
        with tempfile.TemporaryDirectory() as folder:
            with open(os.path.join(folder, p.Plugin.ID_CACHE), "w", encoding="utf-8") as f:
                json.dump({"series:seriestitle:2020": [None, __import__("time").time()]}, f)  # TMDB renamed it
            known = {"series:seriestitle:2020": ["77", "Series Title", 2020, None]}
            _r, calls, saved, plugin = self.run_find(folder, self.CANDS, {}, known=known)
            self.assertNotIn(("series", "Series Title", 2020), calls)
            self.assertEqual(saved, [(3, "77")])
            with open(os.path.join(folder, p.Plugin.ID_CACHE), encoding="utf-8") as f:
                self.assertEqual(json.load(f)["series:seriestitle:2020"][0], None)  # the cache stays TMDB's

    def test_known_ids_keep_only_names_of_one_id(self):
        plugin = p.Plugin()
        rows = {"series": [(1, "10", "Code Name: Show", 2023, ""), (1, "10", "Show", 2023, ""),
                           (2, "20", "Twin", 2020, ""), (3, "30", "Twin", 2020, ""), (4, None, "Only Imdb", 2020, "")],
                "movie": []}
        with mock.patch.dict("sys.modules", fake_django()), \
                mock.patch.object(plugin, "_stored_names", side_effect=lambda c: iter(rows[c])):
            known = plugin._known_ids("both")
        self.assertEqual(known, {"series:codenameshow:2023": ["10", "Code Name: Show", 2023, None],
                                 "series:show:2023": ["10", "Show", 2023, None]})

    def test_stored_name_is_cleaned_and_needs_a_year(self):
        plugin = p.Plugin()
        self.assertEqual(list(plugin._stored_name(5, ("10", None, "", "show"), "EN - Code Name: Show (2023) (US)")),
                         [(5, "10", "Code Name: Show", 2023, "")])
        self.assertEqual(list(plugin._stored_name(5, ("10", 2021, "", "x"), "Show")), [(5, "10", "Show", 2021, "")])
        self.assertEqual(list(plugin._stored_name(5, ("10", None, "", "x"), "Show")), [])  # no year

    def test_stored_name_skips_the_titles_own_name(self):
        plugin = p.Plugin()
        self.assertEqual(list(plugin._stored_name(5, ("10", 2019, "", "movietitle"), "EN - Movie Title (2019) (US)")), [])

    def test_dry_run_saves_nothing(self):
        with tempfile.TemporaryDirectory() as folder:
            _r, calls, saved, _p = self.run_find(folder, self.CANDS, {"Series Title": ["9", "Series Title", 2020, None]}, dry=True)
            self.assertEqual(saved, [])
            self.assertEqual(len(calls), 2)

    def test_sample_writes_nothing_but_its_report(self):
        with tempfile.TemporaryDirectory() as folder:
            answers = {"Movie Title": ["5", "Movie Title", 2020, None]}
            result, _calls, saved, plugin = self.run_find(folder, self.CANDS, answers, sample=True)
            self.assertEqual(saved, [])
            self.assertFalse(os.path.exists(os.path.join(folder, p.Plugin.ID_CACHE)))
            with open(os.path.join(folder, p.Plugin.ID_SAMPLE_REPORT), encoding="utf-8") as f:
                self.assertEqual(len(f.read().splitlines()), 2)
            self.assertIn("2 matched exactly once (66%)", result["message"])

    def test_stop_keeps_what_was_searched_for_next_time(self):
        with tempfile.TemporaryDirectory() as folder:
            many = [("movie", i, f"Title {i}", 2000, "", "", f"EN| Title {i}") for i in range(500)]
            _r, calls, saved, plugin = self.run_find(folder, many, {}, stop_after=50)
            self.assertTrue(plugin.state.read()["stopped"])
            self.assertLess(len(calls), 500)
            with open(os.path.join(folder, p.Plugin.ID_CACHE), encoding="utf-8") as f:
                cached = len(json.load(f))
            self.assertGreaterEqual(cached, 1)
            self.assertFalse(os.path.exists(plugin.state.stop_path))
            _r, calls, _s, _p = self.run_find(folder, many, {})
            self.assertEqual(len(calls), 500 - cached)

    def refresh(self, settings, stopped=False):
        plugin = p.Plugin()
        plugin.state = mock.Mock()
        plugin.state.busy.return_value = False
        plugin.state.has.return_value = False
        plugin.state.chain = None
        plugin.state.dir = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, plugin.state.dir, True)
        order = []
        account = mock.Mock(id=33)
        account.name = "Provider"

        def step(n):
            def call(*a, **k):
                order.append((n, k.get("find")) if n == "_rename_run" else n)
                if n == "_tidy_no_id":
                    return n
                return {"message": n, "stopped": stopped} if n == "_find_ids" else {"message": n}
            return call
        for name in ("_tidy_no_id", "_find_ids", "_group_categories", "_fix_images", "_rename_run"):
            setattr(plugin, name, step(name))
        with mock.patch.object(plugin, "_event_account", return_value=account), \
                mock.patch.object(plugin, "_vod_enabled", return_value=True), \
                mock.patch.object(plugin, "_wait_for_vod_scan", return_value=True), \
                mock.patch.object(plugin, "_pending", return_value=[]), \
                mock.patch.object(plugin, "_vod_accounts", return_value=([account], [])):
            result = plugin._on_m3u_refresh(settings, {})
        return order, result

    def test_after_a_scan_ids_are_always_found_first_and_renamed_last(self):
        order, _r = self.refresh({"tmdb_api_key": "k", "tidy_no_id": True})
        self.assertEqual(order[0], "_find_ids")
        self.assertIn(("_rename_run", False), order)  # IDs already found: not searched twice
        # joins by name need the clean names of the titles with an ID: renames first
        self.assertLess(order.index(("_rename_run", False)), order.index("_tidy_no_id"))
        self.assertLess(order.index("_tidy_no_id"), order.index("_group_categories"))
        order, _r = self.refresh({"tidy_no_id": True})  # no key: no TMDB at all
        self.assertNotIn("_find_ids", order)
        self.assertNotIn(("_rename_run", False), order)

    def test_a_stop_while_finding_after_a_scan_skips_the_rename(self):
        order, result = self.refresh({"tmdb_api_key": "k"}, stopped=True)
        self.assertNotIn(("_rename_run", False), order)
        self.assertIn("not renamed", result["message"])

    def run_rename(self, folder, find_result, dry=False, rows=()):
        """Rename Run with step 1 faked; rows: (pk, tmdb_id, custom_properties) of titles with an ID."""
        plugin = p.Plugin()
        plugin.state = temp_state(folder)
        calls = []

        def find_ids(settings, account=None, sample=False, notify=True, chained=False):
            calls.append(("find", chained, notify, bool(settings.get("dry_run"))))
            plugin.state.write({"running": chained and not find_result.get("stopped"), "action": "find_ids",
                                "phase": 1, "stopped": bool(find_result.get("stopped"))})
            return find_result

        model = mock.MagicMock()
        model.objects.exclude.return_value.values_list.return_value.iterator.return_value = list(rows)
        vod = mock.MagicMock(Movie=model, Series=model)
        modules = dict(fake_django(), **{"django.db.models": mock.MagicMock(), "apps": mock.MagicMock(),
                                         "apps.vod": mock.MagicMock(models=vod), "apps.vod.models": vod})
        with mock.patch.dict("sys.modules", modules), \
                mock.patch.object(plugin, "_find_ids", side_effect=find_ids), \
                mock.patch.object(p.Plugin, "_lookup", side_effect=lambda *a: calls.append(("lookup", a[3])) or None), \
                mock.patch.object(plugin, "_name_without_prefix", return_value=None), \
                mock.patch.object(plugin, "_tag_duplicates", return_value=None), \
                mock.patch.object(plugin, "_notify") as notify:
            result = plugin._rename_run({"tmdb_api_key": "k", "dry_run": dry, "scope": "movies",
                                         "requests_per_second": 1000})
        return result, calls, plugin, notify

    def test_rename_run_finds_ids_first_in_the_same_run(self):
        with tempfile.TemporaryDirectory() as folder:
            found = {"status": "ok", "message": "Rename Run step 1 of 2: found", "stopped": False, "total": 3}
            result, calls, plugin, notify = self.run_rename(folder, found, rows=[(1, "5", {})])
            self.assertEqual(calls[0], ("find", True, False, False))  # chained, silent: one notice at the end
            self.assertEqual(calls[1:], [("lookup", "5")])  # then the rename
            st = plugin.state.read()
            self.assertEqual((st["action"], st["phase"], st["running"]), ("rename_run", 2, False))
            self.assertTrue(result["message"].startswith("Rename Run step 1 of 2: found\nStep 2 of 2: Rename run finished"))
            self.assertEqual(notify.call_count, 1)
            self.assertFalse(os.path.exists(plugin.state.stop_path))

    def test_rename_run_passes_dry_run_to_the_find_step(self):
        with tempfile.TemporaryDirectory() as folder:
            found = {"status": "ok", "message": "m", "stopped": False, "total": 0}
            result, calls, _p, _n = self.run_rename(folder, found, dry=True)
            self.assertEqual(calls[0], ("find", True, False, True))
            self.assertIn("every title has an ID", result["message"])

    def test_a_stop_while_finding_stops_the_rename_too(self):
        with tempfile.TemporaryDirectory() as folder:
            stopped = {"status": "ok", "message": "Rename Run step 1 of 2: stopped", "stopped": True, "total": 9}
            result, calls, plugin, notify = self.run_rename(folder, stopped, rows=[(1, "5", {})])
            self.assertEqual([c[0] for c in calls], ["find"])  # no lookups for renaming
            self.assertFalse(plugin.state.read()["running"])
            self.assertIn("stopped before renaming", result["message"])
            self.assertEqual(notify.call_count, 1)

    def test_a_stop_set_after_finding_is_kept_for_the_rename(self):
        with tempfile.TemporaryDirectory() as folder:
            state = temp_state(folder)
            state.flag(state.stop_path, True)  # pressed between the steps
            found = {"status": "ok", "message": "m", "stopped": False, "total": 1}
            _r, calls, plugin, _n = self.run_rename(folder, found, rows=[(1, "5", {}), (2, "6", {})])
            self.assertTrue(plugin.state.read()["stopped"])
            self.assertFalse(os.path.exists(plugin.state.stop_path))

    def test_chained_find_keeps_the_run_going_and_the_stop_flag(self):
        with tempfile.TemporaryDirectory() as folder:
            plugin = p.Plugin()
            plugin.state = temp_state(folder)
            settings = {"tmdb_api_key": "k", "dry_run": False, "requests_per_second": 1000}
            with mock.patch.dict("sys.modules", fake_django()), \
                    mock.patch.object(plugin, "_id_candidates", return_value=self.CANDS), \
                    mock.patch.object(p.Plugin, "_find_id", return_value=None), \
                    mock.patch.object(plugin, "_notify") as notify, \
                    mock.patch.object(p.time, "sleep"):
                result = plugin._find_ids(settings, chained=True)
            st = plugin.state.read()
            self.assertTrue(st["running"])  # step 2 follows: no gap for another run to start in
            self.assertEqual(st["phase"], 1)
            self.assertIn("step 1 of 2", result["message"])
            self.assertIn("finished", result["message"])
            self.assertEqual((result["stopped"], result["total"]), (False, 3))
            notify.assert_not_called()

    def test_after_scan_setting_is_gone_and_actions_run_in_the_background(self):
        self.assertNotIn("find_ids_after_scan", {f["id"] for f in p._MANIFEST["fields"]})
        actions = {a["id"]: a for a in p._MANIFEST["actions"]}
        self.assertTrue(actions["find_ids"]["async"] and actions["find_ids_sample"]["async"])
        self.assertTrue(actions["rename_run"]["async"])
        self.assertIn("finds TMDB IDs", actions["rename_run"]["description"])
        self.assertEqual(p.MARK, "imdb_titles")


class StableIds(unittest.TestCase):
    """VOD scans keep the title a known stream belongs to, and skip removed streams."""

    class Movie:  # the lookup goes by the model's name
        pass

    def lookup(self, found, pins):
        original = mock.Mock(return_value=dict(found))
        wrapped = p._wrap_lookup(original)
        p._PINS.rows = pins
        self.addCleanup(setattr, p._PINS, "rows", None)
        return wrapped, original

    def test_a_miss_gets_the_title_its_stream_belongs_to(self):
        renamed = object()
        wrapped, original = self.lookup({}, {"Movie": {("EN - Movie Title (2024)", ""): {7: renamed}}})
        out = wrapped(self.Movie, [("EN - Movie Title (2024)", 2024, "")])
        self.assertIs(out[("EN - Movie Title (2024)", 2024, "")], renamed)
        original.assert_called_once()

    def test_dispatcharrs_own_match_wins(self):
        own, renamed = object(), object()
        key = ("Movie Title", 2024, "")
        wrapped, _o = self.lookup({key: own}, {"Movie": {("Movie Title", ""): {7: renamed}}})
        self.assertIs(wrapped(self.Movie, [key])[key], own)

    def test_two_titles_for_one_name_or_another_language_are_left_to_dispatcharr(self):
        wrapped, _o = self.lookup({}, {"Movie": {("Movie Title", ""): {7: object(), 8: object()},
                                                 ("Other Title", "de"): {9: object()}}})
        self.assertEqual(wrapped(self.Movie, [("Movie Title", 2024, ""), ("Other Title", 2024, "")]), {})

    def test_no_pins_outside_a_batch(self):
        wrapped, _o = self.lookup({}, None)
        self.assertEqual(wrapped(self.Movie, [("Movie Title", 2024, "")]), {})

    def test_a_failing_batch_preparation_still_runs_the_scan_unchanged(self):
        original = mock.Mock(return_value="done")
        wrapped = p._wrap_batch("movie", original)
        batch = [{"stream_id": 1, "name": "Movie Title"}]
        with mock.patch.object(p, "_prepare_batch", side_effect=RuntimeError("boom")), \
                self.assertLogs(p.LOGGER_NAME, "ERROR"):
            self.assertEqual(wrapped("account", batch, {}, {}), "done")
        original.assert_called_once_with("account", batch, {}, {})
        self.assertIsNone(p._PINS.rows)

    def test_pins_are_cleared_after_each_batch(self):
        def prepare(ctype, account, batch):
            p._PINS.rows = {"Movie": {}}
            return batch[:1]
        seen = []
        original = mock.Mock(side_effect=lambda a, b, *x: seen.append((b, p._PINS.rows)))
        with mock.patch.object(p, "_prepare_batch", side_effect=prepare):
            p._wrap_batch("movie", original)("account", [1, 2], {}, {})
        self.assertEqual(seen, [([1], {"Movie": {}})])
        self.assertIsNone(p._PINS.rows)

    def test_patching_twice_wraps_dispatcharrs_original_once(self):
        tasks = mock.Mock(spec=["lookup_by_name_year", "process_movie_batch", "process_series_batch"])
        originals = {n: (lambda *a, **k: None) for n in ("lookup_by_name_year", "process_movie_batch", "process_series_batch")}
        for name, original in originals.items():
            setattr(tasks, name, original)
        vod = mock.Mock(tasks=tasks)
        with mock.patch.dict("sys.modules", {"apps": mock.Mock(vod=vod), "apps.vod": vod, "apps.vod.tasks": tasks}):
            p._patch_vod_scan()
            p._patch_vod_scan()  # a plugin reload
        for name, original in originals.items():
            self.assertIs(getattr(tasks, name).clean_titles_original, original)

    def loader(self, before=1.0, after=1.0):
        manager = mock.Mock(_last_reload_token=before)
        manager.discover_plugins.side_effect = lambda **k: setattr(manager, "_last_reload_token", after)
        loader = mock.Mock()
        loader.PluginManager.get.return_value = manager
        plugins = mock.Mock(loader=loader)
        modules = {"apps": mock.Mock(plugins=plugins), "apps.plugins": plugins, "apps.plugins.loader": loader}
        return manager, mock.patch.dict("sys.modules", modules)

    def test_a_vod_scan_loads_the_newest_plugin_code_first(self):
        manager, modules = self.loader(before=1.0, after=2.0)
        with modules, self.assertLogs(p.LOGGER_NAME, "INFO") as logs:
            p._fresh_plugins_before_scan(task=types.SimpleNamespace(name=p.SCAN_TASK))
        manager.discover_plugins.assert_called_once_with(sync_db=False, use_cache=True, release_connections=False)
        self.assertIn("newest plugin code", logs.output[0])

    def test_other_tasks_never_reload_plugins(self):
        manager, modules = self.loader()
        with modules:
            p._fresh_plugins_before_scan(task=types.SimpleNamespace(name="apps.m3u.tasks.refresh_single_m3u_account"))
            p._fresh_plugins_before_scan(sender=None, task=None)
        manager.discover_plugins.assert_not_called()

    def test_a_failing_reload_check_still_lets_the_scan_run(self):
        manager, modules = self.loader()
        manager.discover_plugins.side_effect = RuntimeError("boom")
        with modules, self.assertLogs(p.LOGGER_NAME, "ERROR"):
            p._fresh_plugins_before_scan(task=types.SimpleNamespace(name=p.SCAN_TASK))

    def test_the_scan_hook_is_connected_once_per_process(self):
        signals = mock.Mock()
        celery = mock.Mock(signals=signals)
        with mock.patch.dict("sys.modules", {"celery": celery, "celery.signals": signals}):
            p._hook_vod_scan()
            p._hook_vod_scan()  # a plugin reload
        for call in signals.task_prerun.connect.call_args_list:
            self.assertEqual(call.kwargs, {"weak": False, "dispatch_uid": "clean_titles_fresh_before_vod_scan"})

    def test_skip_list_is_kept_per_rule(self):
        with tempfile.TemporaryDirectory() as folder:
            plugin = p.Plugin()
            plugin.state = temp_state(folder)
            settings = {"language": "en-US", "keep_anime": True}
            with mock.patch.object(p, "_data_dir", return_value=folder):
                skips = plugin._language_skips_for(settings)
                skips["movie"]["3:100"] = ["XX - Movie Title", 1]
                plugin._save_language_skips(skips)
                self.assertEqual(plugin._language_skips_for(settings)["movie"], {"3:100": ["XX - Movie Title", 1]})
                self.assertEqual(plugin._language_skips_for(dict(settings, keep_anime=False))["movie"], {})
                plugin._clear_language_skips()
                self.assertEqual(p._language_skips(), {})

    def test_language_rule_matches_the_filter(self):
        self.assertEqual(p._language_rule({"language": "en-GB", "keep_anime": False}), ["en", False])
        self.assertEqual(p._language_rule({}), [p.Plugin._default("language").split("-")[0].lower(),
                                                bool(p.Plugin._default("keep_anime"))])


if __name__ == "__main__":
    unittest.main()


def account(i, name=None):
    a = mock.Mock(id=i)
    a.name = name or f"Account {i}"
    return a


class RunAll(unittest.TestCase):
    """2.4: Run All / Preview All, the run lock, coalesced after-scan chains, new accounts."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.plugin = p.Plugin()
        self.plugin.state = temp_state(folder.name)
        self.calls = []
        self.accounts = [account(1), account(2)]

    def fake_steps(self, fail=(), stop_in=None):
        plugin, calls = self.plugin, self.calls

        def make(name, result=None):
            def step(settings, *a, **k):
                calls.append((name, bool(settings.get("dry_run")), k.get("remove"), k.get("account")))
                if name in fail:
                    raise RuntimeError("https://api.themoviedb.org/3?api_key=SECRETKEY")
                if name == stop_in:
                    plugin.state.flag(plugin.state.stop_path, True)
                return {"status": "ok", "message": f"{name} done"} if result is None else result
            return step

        plugin._find_ids = make("find")
        plugin._tidy_no_id = lambda s: calls.append(("tidy", bool(s.get("dry_run")), None, None)) or "tidy done"
        plugin._unify_series = make("unify")
        plugin._group_categories = make("categories")
        plugin._language_filter = make("language")
        plugin._fix_images = make("images")
        plugin._rename_run = make("rename")
        plugin._unmapped_categories = make("unmapped")
        plugin._notify = mock.Mock()
        plugin._clear_language_skips = mock.Mock()

    def run_all(self, settings, preview=False, legacy=False, ignored=(), action=None):
        settings = dict({"tmdb_api_key": "SECRETKEY", "dry_run": False}, **settings)
        with mock.patch.object(self.plugin, "_wait_for_scans", return_value=True), \
                mock.patch.object(self.plugin, "_vod_accounts", return_value=(self.accounts, list(ignored))), \
                mock.patch.object(self.plugin, "_legacy_series", return_value=legacy), \
                mock.patch.object(self.plugin, "_take_pending", return_value=[]):
            if action:
                return self.plugin.run(action, {}, {"settings": settings})
            return self.plugin._run_all(settings, preview=preview)

    def names(self):
        return [c[0] for c in self.calls]

    def test_steps_run_in_order_and_unify_only_with_legacy_rows(self):
        self.fake_steps()
        result = self.run_all({"tidy_no_id": True})
        self.assertEqual(self.names(), ["find", "language", "images", "rename", "tidy", "categories", "unmapped"])
        self.assertIn("6/8 Unify Series: skipped", result["message"])
        self.calls.clear()
        self.run_all({}, legacy=True)
        self.assertEqual(self.names(), ["find", "language", "images", "rename", "unify", "categories", "unmapped"])
        self.assertEqual(self.plugin._notify.call_count, 2)  # one notice per run, not per step

    def test_language_step_removes_only_with_the_filter_on(self):
        self.fake_steps()
        self.run_all({"language_filter": True})
        self.assertEqual([c[2] for c in self.calls if c[0] == "language"], [True])
        self.plugin._clear_language_skips.assert_not_called()
        self.calls.clear()
        self.run_all({"language_filter": False})
        self.assertEqual([c[2] for c in self.calls if c[0] == "language"], [False])
        self.plugin._clear_language_skips.assert_called_once()  # off: as after a scan

    def test_preview_forces_dry_run_everywhere_and_keeps_queues(self):
        self.fake_steps()
        self.plugin._pending(add=7)
        result = self.run_all({"language_filter": True, "tidy_no_id": True}, preview=True, legacy=True)
        self.assertTrue(all(c[1] for c in self.calls))
        self.assertEqual([c[2] for c in self.calls if c[0] == "language"], [False])  # preview only
        self.plugin._clear_language_skips.assert_not_called()
        self.assertEqual(self.plugin._pending(), [7])  # left for the next real run
        self.assertFalse(os.path.exists(os.path.join(self.plugin.state.dir, p.Plugin.ACCOUNTS_SEEN)))
        self.assertIn("Preview All (dry run", result["message"])
        with open(os.path.join(self.plugin.state.dir, p.Plugin.RUN_ALL_REPORT), encoding="utf-8") as f:
            self.assertIn("8/8 Unmapped categories", f.read())

    def test_real_run_clears_the_queue_and_records_accounts(self):
        self.fake_steps()
        self.plugin._pending(add=7)
        self.run_all({})
        self.assertEqual(self.plugin._pending(), [])
        with open(os.path.join(self.plugin.state.dir, p.Plugin.ACCOUNTS_SEEN), encoding="utf-8") as f:
            self.assertEqual(set(json.load(f)), {"1", "2"})

    def test_a_failing_step_is_reported_and_later_steps_run(self):
        self.fake_steps(fail=("language",))
        result = self.run_all({})
        self.assertEqual(self.names()[-4:], ["images", "rename", "categories", "unmapped"])
        self.assertIn("2/8 Language filter FAILED", result["message"])
        self.assertNotIn("SECRETKEY", result["message"])
        self.assertNotIn("SECRETKEY", json.dumps(self.plugin.state.read()))

    def test_finding_ids_failing_skips_only_the_rename(self):
        self.fake_steps(fail=("find",))
        result = self.run_all({})
        self.assertNotIn("rename", self.names())
        self.assertIn("images", self.names())
        self.assertIn("unmapped", self.names())
        self.assertIn("4/8 Rename + tag duplicates: skipped: finding IDs failed", result["message"])

    def test_no_key_skips_tmdb_steps(self):
        self.fake_steps()
        result = self.run_all({"tmdb_api_key": ""})
        self.assertEqual(self.names(), ["language", "images", "categories", "unmapped"])
        self.assertIn("No TMDB API key", result["message"])

    def test_stop_between_steps_ends_the_chain(self):
        self.fake_steps(stop_in="images")
        result = self.run_all({})
        self.assertEqual(self.names(), ["find", "language", "images"])
        self.assertTrue(result["stopped"])
        self.assertIn("Stopped after step 3", result["message"])
        st = self.plugin.state.read()
        self.assertEqual((st["action"], st["running"], st["stopped"]), ("run_all", False, True))

    def test_a_step_inside_a_chain_keeps_the_stop_flag(self):
        state = self.plugin.state
        state.flag(state.stop_path, True)
        state.chain = "Run All step 2/8: x"
        self.plugin._clear_stop()
        self.assertTrue(state.has(state.stop_path))
        state.chain = None
        self.plugin._clear_stop()
        self.assertFalse(state.has(state.stop_path))

    def test_status_shows_the_step_and_stays_running_between_steps(self):
        state = self.plugin.state
        state.chain = "Run All step 4/8: Streaming categories"
        st = {"running": False, "action": "fix_images", "dry_run": False}
        state.write(st)
        self.assertFalse(st["running"])  # the step's own record is untouched
        saved = state.read()
        self.assertTrue(saved["running"])
        self.assertTrue(self.plugin._describe(saved).startswith("Run All step 4/8: Streaming categories\n"))
        state.chain = None

    def test_non_xtream_vod_accounts_are_listed(self):
        self.fake_steps()
        result = self.run_all({}, ignored=["Plain M3U"])
        self.assertIn("never scans VOD for (not Xtream): Plain M3U", result["message"])

    def test_button_takes_the_lock_and_lets_it_go(self):
        self.fake_steps()
        with mock.patch.dict("sys.modules", fake_django()):
            result = self.run_all({}, action="run_all")
        self.assertEqual(result["status"], "ok")
        self.assertFalse(os.path.exists(self.plugin.state.lock_path))
        self.assertFalse(self.plugin.state.busy())

    def test_a_button_is_refused_while_a_chain_holds_the_lock(self):
        other = temp_state(self.plugin.state.dir)
        self.assertTrue(other.lock("after_scan"))
        self.fake_steps()
        with mock.patch.dict("sys.modules", fake_django()):
            result = self.run_all({}, action="run_all")
        self.assertEqual(result["status"], "error")
        self.assertEqual(self.calls, [])
        self.assertTrue(other.locked())

    def test_a_stale_lock_is_taken_over(self):
        other = temp_state(self.plugin.state.dir)
        self.assertTrue(other.lock("x"))
        self.assertFalse(self.plugin.state.lock("y"))
        old = time.time() - p._State.STALE_SECONDS - 5
        os.utime(other.lock_path, (old, old))
        self.assertTrue(self.plugin.state.lock("y"))
        self.plugin.state.unlock()

    def test_an_event_during_a_run_is_queued_not_started(self):
        other = temp_state(self.plugin.state.dir)
        other.lock("run_all")
        acc = account(5)
        with mock.patch.object(self.plugin, "_event_account", return_value=acc), \
                mock.patch.object(self.plugin, "_vod_enabled", return_value=True), \
                mock.patch.object(self.plugin, "_after_scan") as after:
            result = self.plugin._on_m3u_refresh({}, {})
        after.assert_not_called()
        self.assertIn("queued", result["message"])
        self.assertEqual(self.plugin._pending(), [5])

    def test_a_manual_run_drains_the_queue_at_its_end(self):
        self.fake_steps()
        self.plugin._pending(add=3)
        seen = []

        def after(settings, acc=None):
            seen.append(self.plugin._pending(take_all=True))
            return {"status": "ok", "message": "after scan done"}

        with mock.patch.dict("sys.modules", fake_django()), \
                mock.patch.object(self.plugin, "_after_scan", side_effect=after):
            result = self.plugin.run("fix_images", {}, {"settings": {"dry_run": False}})
        self.assertEqual(seen, [[3]])
        self.assertIn("after scan done", result["message"])
        self.assertFalse(self.plugin.state.locked())

    def test_queued_ids_of_deleted_or_vod_off_accounts_are_dropped(self):
        self.plugin._pending(add=1)
        self.plugin._pending(add=2)
        self.plugin._pending(add=9)  # deleted
        accounts = {1: account(1), 2: account(2)}
        model = mock.Mock()
        model.objects.filter.side_effect = lambda pk__in: mock.Mock(
            order_by=lambda _f: [accounts[i] for i in pk__in if i in accounts])
        m3u = mock.Mock(M3UAccount=model)
        with mock.patch.dict("sys.modules", {"apps": mock.Mock(), "apps.m3u": mock.Mock(models=m3u), "apps.m3u.models": m3u}), \
                mock.patch.object(self.plugin, "_vod_enabled", side_effect=lambda a: a.id == 1):
            taken = self.plugin._take_pending()
        self.assertEqual([t[0].id for t in taken], [1])
        self.assertEqual(self.plugin._pending(), [])

    def after_scan(self, first, pending, settings=None, seen=None, steps_fail=()):
        """_after_scan with fake steps; pending: accounts that turn up queued while it waits."""
        self.fake_steps(fail=steps_fail)
        queue = list(pending)
        if seen is not None:
            with open(os.path.join(self.plugin.state.dir, p.Plugin.ACCOUNTS_SEEN), "w", encoding="utf-8") as f:
                json.dump({str(i): 1 for i in seen}, f)

        def take():
            out = [(a, 0, 0) for a in queue]
            queue.clear()
            return out

        settings = dict({"tmdb_api_key": "k", "dry_run": False, "tidy_no_id": True, "language_filter": True}, **(settings or {}))
        with mock.patch.object(self.plugin, "_wait_for_vod_scan", return_value=True), \
                mock.patch.object(self.plugin, "_take_pending", side_effect=take), \
                mock.patch.object(self.plugin, "_legacy_series", return_value=False), \
                mock.patch.object(self.plugin, "_vod_accounts", return_value=([first, *pending], [])):
            return self.plugin._after_scan(settings, first)

    def test_several_accounts_share_one_pass_of_the_global_steps(self):
        accs = [account(1), account(2), account(3)]
        self.after_scan(accs[0], accs[1:])
        names = self.names()
        self.assertEqual(names.count("categories"), 1)
        self.assertEqual(names.count("tidy"), 1)
        self.assertEqual(names.count("language"), 1)
        self.assertEqual(names[:3], ["find", "find", "find"])  # each account's IDs as its scan ends
        per = [(c[0], c[3].id) for c in self.calls if c[0] in ("images", "rename")]
        self.assertEqual(per, [("images", 1), ("rename", 1), ("images", 2), ("rename", 2), ("images", 3), ("rename", 3)])
        self.assertLess(names.index("language"), names.index("rename"))
        # every account's renames are done before titles with no ID are joined by name
        self.assertGreater(names.index("tidy"), max(i for i, n in enumerate(names) if n == "rename"))
        self.assertEqual(names[-1], "categories")
        self.assertIsNone(self.plugin.state.chain)

    def test_a_find_failure_after_a_scan_skips_only_that_rename(self):
        result = self.after_scan(account(1), [], steps_fail=("find",))
        self.assertNotIn("rename", self.names())
        self.assertIn("images", self.names())
        self.assertIn("not renamed", result["message"])

    def test_a_new_account_gets_a_first_full_run_once(self):
        acc = account(4, "New One")
        self.after_scan(acc, [], seen=[1])
        self.assertIn("unmapped", self.names())
        titles = [c.kwargs.get("title") for c in self.plugin._notify.call_args_list]
        self.assertIn("Clean Titles: new account: first full run done", titles)
        self.calls.clear()
        self.after_scan(acc, [])
        self.assertNotIn("unmapped", self.names())

    def test_accounts_there_before_the_upgrade_are_not_new(self):
        acc = account(4)
        self.after_scan(acc, [])  # no accounts_seen file yet: made from the current accounts
        self.assertNotIn("unmapped", self.names())

    def wait(self, running):
        clock = [1000.0]
        relation = mock.Mock()
        relation.objects.filter.return_value.exists.return_value = False
        models = mock.Mock(M3UMovieRelation=relation, M3USeriesRelation=relation)
        self.plugin.state = mock.Mock(chain=None)
        self.plugin.state.has.return_value = False
        with mock.patch.dict("sys.modules", {"apps.vod.models": models, "apps.vod": mock.Mock(), "apps": mock.Mock()}), \
                mock.patch.object(p, "_aware", lambda t: t), \
                mock.patch.object(self.plugin, "_vod_scan_running", side_effect=running), \
                mock.patch.object(p.time, "time", side_effect=lambda: clock[0]), \
                mock.patch.object(p.time, "sleep", side_effect=lambda s: clock.__setitem__(0, clock[0] + s)):
            ok = self.plugin._wait_for_vod_scan(account(1), 1000.0, mock.Mock())
        return ok, clock[0] - 1000.0

    def test_a_scan_seen_running_is_waited_for_past_an_hour(self):
        calls = iter([True] * 600 + [False])
        ok, waited = self.wait(lambda _i: next(calls))
        self.assertTrue(ok)
        self.assertGreater(waited, 3600)
        self.assertLess(waited, p.Plugin.VOD_WAIT_SEEN_MAX)
        ok, waited = self.wait(lambda _i: True)  # never ends: capped
        self.assertGreaterEqual(waited, p.Plugin.VOD_WAIT_SEEN_MAX)

    def test_a_scan_never_seen_still_goes_after_five_minutes(self):
        ok, waited = self.wait(lambda _i: None)
        self.assertTrue(ok)
        self.assertLessEqual(waited, p.Plugin.VOD_WAIT_START + 10)

    def test_manifest_buttons(self):
        actions = {a["id"]: a for a in p._MANIFEST["actions"]}
        self.assertEqual(p._MANIFEST["version"], "2.4")
        self.assertTrue(actions["run_all"]["async"] and actions["run_all_preview"]["async"])
        self.assertIn("DELETED", actions["run_all"]["confirm"]["message"])
        self.assertNotIn("confirm", actions["run_all_preview"])
        self.assertNotIn("both providers", json.dumps(p._MANIFEST))
        self.assertIn("run_all", p.Plugin._BACKGROUND)
        self.assertEqual(p.MARK, "imdb_titles")

    def test_settings_page_layout(self):
        # Dispatcharr 0.34 drops multi-selects and sections from manifest version 0.
        self.assertEqual(p._MANIFEST["manifest_version"], 1)
        fields = p._MANIFEST["fields"]
        sections = {f["id"] for f in fields if f["type"] == "section"}
        for f in fields:
            if f["type"] != "section":
                self.assertIn(f.get("section"), sections, f["id"])
            self.assertLessEqual(len(f.get("help_text", "")), 100, f["id"])
        actions = p._MANIFEST["actions"]
        self.assertEqual([a["id"] for a in actions[:2]], ["run_all", "run_all_preview"])
        for a in actions:
            self.assertLessEqual(len(a["description"]), 100, a["id"])
        confirmed = {a["id"] for a in actions if a.get("confirm", {}).get("required")}
        self.assertEqual(confirmed, {"run_all", "unify_series", "language_remove",
                                     "revert_unify", "revert_groups", "revert_all"})


class ScanEndCheck(unittest.TestCase):
    """The 2026-12-06 duplicate: one account's copy of a new show kept its own entry. That
    account's VOD scan was taken as finished 8 s after it started (a scan stamps every title it
    sees with its START time, and only the DVR worker's inspect reply came back), so its IDs were
    found before the scan had even made the show; nothing joined it afterwards."""

    def scan_check(self, lock_held, replies, queues):
        redis = mock.Mock()
        redis.exists.return_value = lock_held
        redis.scan_iter.return_value = iter(["task_lock_refresh_vod_content_33"] if lock_held else [])
        core = mock.Mock()
        core.utils.RedisClient.get_client.return_value = redis
        insp = mock.Mock()
        insp.active_queues.return_value = queues
        insp.active.return_value = replies
        insp.reserved.return_value = replies
        insp.scheduled.return_value = replies
        celery = mock.Mock()
        celery.celery.app.control.inspect.return_value = insp
        modules = {"core": core, "core.utils": core.utils, "dispatcharr": celery, "dispatcharr.celery": celery.celery}
        with mock.patch.dict("sys.modules", modules):
            return p.Plugin()._vod_scan_running(33), p.Plugin()._vod_scan_running(None)

    QUEUES = {"default@x": [{"name": "celery"}, {"name": "plugins"}], "dvr@x": [{"name": "dvr"}]}

    def test_dispatcharrs_scan_lock_means_running(self):
        self.assertEqual(self.scan_check(True, {"dvr@x": []}, self.QUEUES), (True, True))

    def test_only_the_dvr_worker_answering_is_not_a_no(self):
        self.assertEqual(self.scan_check(False, {"dvr@x": []}, {"dvr@x": [{"name": "dvr"}]}), (None, None))
        self.assertEqual(self.scan_check(False, {"dvr@x": []}, self.QUEUES), (None, None))

    def test_the_scan_worker_answering_without_the_scan_is_a_no(self):
        self.assertEqual(self.scan_check(False, {"default@x": [], "dvr@x": []}, self.QUEUES), (False, False))
        queued = {"default@x": [{"name": "apps.vod.tasks.refresh_vod_content", "args": "(33,)"}]}
        self.assertEqual(self.scan_check(False, queued, self.QUEUES), (True, True))

    def test_titles_touched_early_in_a_running_scan_do_not_end_the_wait(self):
        relation = mock.Mock()
        relation.objects.filter.return_value.exists.return_value = True  # stamped at the scan's start
        models = mock.Mock(M3UMovieRelation=relation, M3USeriesRelation=relation)
        plugin = p.Plugin()
        plugin.state = mock.Mock(chain=None)
        plugin.state.has.return_value = False
        answers = iter([True, True, True, False])
        sleeps = []
        with mock.patch.dict("sys.modules", {"apps.vod.models": models, "apps.vod": mock.Mock(), "apps": mock.Mock()}), \
                mock.patch.object(p, "_aware", lambda t: t), \
                mock.patch.object(plugin, "_vod_scan_running", side_effect=lambda _i: next(answers)), \
                mock.patch.object(p.time, "sleep", side_effect=sleeps.append):
            self.assertTrue(plugin._wait_for_vod_scan(account(33), time.time(), mock.Mock()))
        self.assertEqual(len(sleeps), 3)  # waited until the scan was really over

    def test_a_found_id_joins_the_other_accounts_copy_renamed_or_not(self):
        keep = types.SimpleNamespace(pk=501, tmdb_id="9001", language="", duration_secs=None,
                                     name="EN - Series Title (ENG - ITA) (2026) (FR)")  # not renamed yet
        row = types.SimpleNamespace(pk=502, tmdb_id=None, imdb_id=None, language="", duration_secs=None,
                                    name="EN| Series Title", custom_properties={})
        series = mock.Mock()
        series.objects.filter.side_effect = lambda **kw: mock.Mock(
            first=lambda: row, exclude=lambda **_k: mock.Mock(first=lambda: keep))
        vm = mock.Mock(Series=series)
        tasks = mock.Mock()
        modules = {"apps": mock.Mock(), "apps.vod": mock.Mock(models=vm, tasks=tasks), "apps.vod.models": vm,
                   "apps.vod.tasks": tasks}
        st = {"joined": 0, "saved": 0, "skipped": 0}
        with mock.patch.dict("sys.modules", modules):
            p.Plugin()._save_found_id("series", 502, "9001", st)
        tasks._absorb_language_row.assert_called_once()
        self.assertIs(tasks._absorb_language_row.call_args.args[0], keep)
        self.assertEqual(st["joined"], 1)

    def test_its_search_name_and_cached_key_meet(self):
        title, year = p.Plugin._search_name("EN| Series Title")
        plugin = p.Plugin()
        self.assertEqual(plugin._id_key("series", title, year or 2026), "series:seriestitle:2026")


class UnmappedCategories(unittest.TestCase):
    class QS:
        def __init__(self, rows):  # rows: (id, account name, account id, category id)
            self.rows = rows

        def all(self):
            return self

        def filter(self, category_id__in=None, id__in=None, m3u_account_id__in=None):
            r = self.rows
            if category_id__in is not None:
                r = [x for x in r if x[3] in category_id__in]
            if id__in is not None:
                r = [x for x in r if x[0] in id__in]
            if m3u_account_id__in is not None:
                r = [x for x in r if x[2] in m3u_account_id__in]
            return UnmappedCategories.QS(r)

        def values_list(self, *fields):
            pick = {"id": 0, "m3u_account__name": 1, "category_id": 3}
            return [tuple(x[pick[f]] for f in fields) for x in self.rows]

    def test_counts_each_accounts_titles_in_categories_the_map_lacks(self):
        cats = {"movie": [types.SimpleNamespace(id=1, name="NETFLIX MOVIES"), types.SimpleNamespace(id=2, name="[EN] KIDS"),
                          types.SimpleNamespace(id=3, name="Uncategorized")], "series": []}
        category = mock.Mock()
        category.objects.filter.side_effect = lambda category_type: mock.Mock(
            exclude=lambda id__in: [c for c in cats[category_type] if c.id not in id__in])
        movie_rel = mock.Mock(objects=self.QS([(10, "A", 1, 2), (11, "A", 1, 9), (12, "B", 2, 9), (13, "B", 2, 1)]))
        vm = mock.Mock(VODCategory=category, M3UMovieRelation=movie_rel, M3USeriesRelation=mock.Mock(objects=self.QS([])))
        plugin = p.Plugin()
        with tempfile.TemporaryDirectory() as folder:
            plugin.state = temp_state(folder)
            data = {"created": {"movie": {"Netflix Kids": 9}}, "orig": {"movie": {"11": 2, "12": 2, "13": 1}}, "used": {}}
            modules = dict(fake_django(), **{"apps": mock.Mock(), "apps.vod": mock.Mock(models=vm), "apps.vod.models": vm})
            with mock.patch.dict("sys.modules", modules), \
                    mock.patch.object(plugin, "_category_map", return_value="[movies]\nNetflix = NETFLIX MOVIES*\n"), \
                    mock.patch.object(plugin, "_groups_data", return_value=data):
                result = plugin._unmapped_categories({"platform_order": ["Netflix"]})
                self.assertEqual(result["unmapped"], 2)
                with open(os.path.join(folder, p.Plugin.UNMAPPED_REPORT), encoding="utf-8") as f:
                    self.assertEqual(f.read().splitlines(), ["A\tmovie\t[EN] KIDS\t2", "B\tmovie\t[EN] KIDS\t1"])
                only_b = mock.Mock(id=2)
                result = plugin._unmapped_categories({"platform_order": ["Netflix"]}, accounts=[only_b])
                self.assertIn("By account: B 1", result["message"])

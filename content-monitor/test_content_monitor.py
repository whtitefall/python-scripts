import argparse
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import content_monitor


class ContentMonitorTests(unittest.TestCase):
    def test_email_failure_preserves_pending_updates_and_fails_cycle(self):
        update = content_monitor.ContentUpdate(
            unique_id="rss:test:1",
            source="rss",
            publisher="Example",
            title="New post",
            url="https://example.com/post",
            published_at=datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            summary="Summary",
        )
        args = argparse.Namespace(send_initial_snapshot=False, dry_run=False)
        config = {
            "recipient_email": "alerts@example.com",
            "max_post_age_days_for_email": 2,
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            state_path = Path(temp_dir) / "state.json"
            state_path.write_text(
                json.dumps(
                    {
                        "initialized": True,
                        "seen_update_ids": [],
                        "pending_notifications": [],
                    }
                ),
                encoding="utf-8",
            )
            with (
                patch.object(content_monitor, "collect_updates", return_value=[update]),
                patch.dict("os.environ", {"SMTP_USER": "sender@example.com", "SMTP_PASSWORD": "bad"}),
                patch.object(content_monitor, "send_email", side_effect=RuntimeError("SMTP rejected")),
            ):
                with self.assertRaisesRegex(RuntimeError, "pending content notifications were preserved"):
                    content_monitor.run_once(args, config, state_path, object())

            saved = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual("rss:test:1", saved["pending_notifications"][0]["unique_id"])

    def test_once_mode_propagates_cycle_failure(self):
        args = argparse.Namespace(
            config="config.json",
            state="state.json",
            once=True,
            send_initial_snapshot=False,
            dry_run=False,
            log_level="INFO",
        )
        with (
            patch.object(content_monitor, "parse_args", return_value=args),
            patch.object(content_monitor, "read_json_file", return_value={"poll_interval_minutes": 60}),
            patch.object(content_monitor, "run_once", side_effect=RuntimeError("delivery failed")),
        ):
            with self.assertRaisesRegex(RuntimeError, "delivery failed"):
                content_monitor.main()


    def test_parse_anthropic_listing_reads_cards(self):
        page = (
            '<ul><li><a href="/research/hero-only"><img alt="Hero"/></a></li></ul>'
            '<article class="card"><header><button>x</button><time>Nov 25, 2026</time></header>'
            '<figure><img alt=""/></figure><div><h3 class="t"><a class="l" href="/research/migrating-api-to-rust">'
            "Migrating our Messages API to Rust &amp; more</a></h3></div></article>"
            '<article class="card"><header><time>Sep 11, 2025</time></header>'
            '<h3><a href="https://www.anthropic.com/research/writing-tools-for-agents"> Writing tools </a></h3></article>'
        )
        updates = content_monitor.parse_anthropic_listing("Anthropic Engineering", "https://www.anthropic.com/engineering", page)
        self.assertEqual(2, len(updates))
        self.assertEqual("https://www.anthropic.com/research/migrating-api-to-rust", updates[0].url)
        self.assertEqual("Migrating our Messages API to Rust & more", updates[0].title)
        self.assertEqual("2026-11-25", updates[0].published_at)
        self.assertEqual("Writing tools", updates[1].title)
        self.assertTrue(updates[0].unique_id.startswith("anthropic:"))

    def test_date_only_posts_show_date_and_pass_age_filter(self):
        update = content_monitor.ContentUpdate("anthropic:1", "anthropic", "A", "T", "u", "2026-11-25", "")
        now = datetime(2026, 11, 27, 12, tzinfo=timezone.utc)
        self.assertEqual("2026-11-25（网站只给日期）", content_monitor.format_published_time_with_age("2026-11-25", now))
        kept, stale = content_monitor.split_updates_by_post_age([update], 7, reference_time=now)
        self.assertEqual([update], kept)

    def test_openai_engineering_rss_parses(self):
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>OpenAI Engineering News</title>'
            "<link>https://openai.com/news/engineering</link><description>d</description>"
            "<item><title>Inside the Codex sandbox</title><link>https://openai.com/index/inside-the-codex-sandbox</link>"
            "<guid>https://openai.com/index/inside-the-codex-sandbox</guid><pubDate>Wed, 18 Nov 2026 08:00:00 GMT</pubDate></item>"
            "</channel></rss>"
        )
        updates = content_monitor.parse_feed_xml("OpenAI Engineering", "rss", "https://openai.com", xml)
        self.assertEqual(1, len(updates))
        self.assertEqual("OpenAI Engineering News", updates[0].publisher)
        self.assertEqual("2026-11-18T08:00:00+00:00", updates[0].published_at)


    def test_ai_summary_added_and_shown_in_email(self):
        item = content_monitor.ContentUpdate("rss:1", "rss", "OpenAI Engineering News", "Inside the Codex sandbox",
                                             "https://openai.com/index/x", "2026-11-18T08:00:00+00:00", "<p>feed text</p>")
        video = content_monitor.ContentUpdate("youtube:1", "youtube", "C", "V", "https://y", "2026-11-18T08:00:00+00:00", "")

        class FakeResp:
            text = "<html><script>x()</script><article><h1>Codex</h1><p>Body &amp; details</p></article></html>"
            def raise_for_status(self):
                pass

        class FakeSession:
            def get(self, url, **kw):
                return FakeResp()

        calls = []

        class FakeMessages:
            def create(self, **kw):
                calls.append(kw)
                return SimpleNamespace(
                    stop_reason="end_turn",
                    content=[SimpleNamespace(type="thinking", thinking=""),
                             SimpleNamespace(type="text", text=" 这篇文章介绍了 Codex 沙箱。\n")],
                )

        fake_client = SimpleNamespace(beta=SimpleNamespace(messages=FakeMessages()))
        config = {"ai_summary": {"enabled": True}}
        with (
            patch.dict("os.environ", {"ANTHROPIC_API_KEY": "k"}),
            patch.object(content_monitor.anthropic, "Anthropic", return_value=fake_client),
        ):
            out = content_monitor.add_ai_summaries([item, video], config, FakeSession())
        self.assertEqual("这篇文章介绍了 Codex 沙箱。", out[0].ai_summary)
        self.assertEqual("", out[1].ai_summary)
        self.assertEqual(1, len(calls))
        kw = calls[0]
        self.assertEqual("claude-opus-5-5", kw["model"])
        self.assertEqual({"effort": "low"}, kw["output_config"])
        self.assertEqual("default", kw["fallbacks"])
        self.assertIn("Codex Body & details", kw["messages"][0]["content"])
        self.assertNotIn("x()", kw["messages"][0]["content"])
        body = content_monitor.format_updates_for_email(out)
        self.assertIn("AI 摘要: 这篇文章介绍了 Codex 沙箱。", body)

    def test_ai_summary_skipped_without_key_or_on_refusal(self):
        item = content_monitor.ContentUpdate("rss:1", "rss", "P", "T", "https://u", "2026-11-18T08:00:00+00:00", "")
        config = {"ai_summary": {"enabled": True}}
        with patch.dict("os.environ", {}, clear=True):
            self.assertEqual([item], content_monitor.add_ai_summaries([item], config, object()))

        class Boom:
            def get(self, url, **kw):
                raise content_monitor.requests.ConnectionError("down")

        refusing = SimpleNamespace(beta=SimpleNamespace(messages=SimpleNamespace(
            create=lambda **kw: SimpleNamespace(stop_reason="refusal", content=[]))))
        with (
            patch.dict("os.environ", {"ANTHROPIC_API_KEY": "k"}),
            patch.object(content_monitor.anthropic, "Anthropic", return_value=refusing),
        ):
            self.assertEqual([item], content_monitor.add_ai_summaries([item], config, Boom()))

    def test_pending_items_keep_ai_summary(self):
        item = content_monitor.ContentUpdate("rss:1", "rss", "P", "T", "u", "2026-11-18", "", ai_summary="摘要")
        restored = content_monitor.deserialize_updates([content_monitor.asdict(item)])
        self.assertEqual("摘要", restored[0].ai_summary)

if __name__ == "__main__":
    unittest.main()

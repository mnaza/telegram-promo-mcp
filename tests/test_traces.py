from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from telethon import types

from tg_promo_mcp.traces import activity, people, sample, traces

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)


def msg(id, text="", *, days_ago=0, media=None, entities=None, fwd_from=None,
        forward=None, sender=None):
    return SimpleNamespace(id=id, date=NOW - timedelta(days=days_ago), message=text,
                           raw_text=text, media=media, entities=entities,
                           fwd_from=fwd_from, forward=forward, sender=sender)


def mention(text, name):
    # Telegram offsets are UTF-16 code units.
    offset = len(text[:text.index(name)].encode("utf-16-le")) // 2
    return types.MessageEntityMention(offset, len(name.encode("utf-16-le")) // 2)


class SampleTests(unittest.TestCase):
    def test_sample_strips_authors_and_truncates(self):
        out = sample([msg(1, "x" * 500, sender=SimpleNamespace(username="bob"))])
        self.assertEqual(set(out[0]), {"id", "date", "text"})
        self.assertEqual(len(out[0]["text"]), 201)
        self.assertTrue(out[0]["text"].endswith("…"))

    def test_sample_marks_media_and_skips_service(self):
        photo = msg(1, "", media=types.MessageMediaPhoto())
        captioned = msg(2, "look", media=types.MessageMediaPhoto())
        service = types.MessageService(3, types.PeerChannel(1), NOW,
                                       types.MessageActionChatJoinedByLink(1))
        out = sample([photo, service, None, captioned])
        self.assertEqual([m["text"] for m in out], ["[media]", "[media] look"])

    def test_sample_oldest_first(self):
        out = sample([msg(2, "new", days_ago=0), msg(1, "old", days_ago=1)])
        self.assertEqual([m["id"] for m in out], [1, 2])


class ActivityTests(unittest.TestCase):
    def test_activity_counts_last_week(self):
        out = activity([msg(1, "a", days_ago=1), msg(2, "b", days_ago=3),
                        msg(3, "c", days_ago=10)], NOW)
        self.assertEqual(out["messages_7d"], 2)
        self.assertEqual(out["last_message_at"], int((NOW - timedelta(days=1)).timestamp()))

    def test_activity_empty(self):
        self.assertEqual(activity([], NOW), {"messages_7d": 0, "last_message_at": None})


class TraceTests(unittest.TestCase):
    def test_traces_mentions_capped_and_people_dropped(self):
        messages = []
        for i in range(12):
            name = f"@channel{i:02d}"
            text = f"see {name}"
            for j in range(12 - i):  # channel00 is the most frequent
                messages.append(msg(i * 100 + j + 1, text, entities=[mention(text, name)]))
        text = "hi @alice"
        messages.append(msg(9999, text, entities=[mention(text, "@alice")]))
        out = traces(messages, known_people={"@alice"})
        mentions = [t for t in out if t[1] == "mention"]
        self.assertEqual(len(mentions), 10)
        self.assertNotIn("@alice", [t[0] for t in mentions])
        self.assertEqual(mentions[0][0], "@channel00")

    def test_traces_mention_after_non_bmp_char(self):
        text = "😀 @emoji_chan"
        out = traces([msg(1, text, entities=[mention(text, "@emoji_chan")])])
        self.assertEqual(out, [("@emoji_chan", "mention", 1)])

    def test_traces_forward_from_public_and_hidden(self):
        chan = types.Channel(5, "News", types.ChatPhotoEmpty(), NOW, broadcast=True, username="news")
        private = types.Channel(6, "Priv", types.ChatPhotoEmpty(), NOW, broadcast=True)
        pub = msg(1, fwd_from=SimpleNamespace(from_id=types.PeerChannel(5), from_name=None),
                  forward=SimpleNamespace(chat=chan))
        priv = msg(2, fwd_from=SimpleNamespace(from_id=types.PeerChannel(6), from_name=None),
                   forward=SimpleNamespace(chat=private))
        hidden = msg(3, fwd_from=SimpleNamespace(from_id=None, from_name="Someone"))
        user = msg(4, fwd_from=SimpleNamespace(from_id=types.PeerUser(7), from_name=None),
                   forward=SimpleNamespace(chat=None))
        out = traces([pub, priv, hidden, user])
        self.assertEqual(out, [("@news", "forward", 1)])  # No username: skipped.

    def test_traces_description_and_hidden_urls(self):
        url = types.MessageEntityTextUrl(0, 4, "https://t.me/other_chat")
        out = traces([msg(5, "here", entities=[url])], about="see t.me/partner_chat")
        self.assertEqual(out, [("@partner_chat", "description", 0), ("@other_chat", "message", 5)])

    def test_boost_link_points_to_the_channel_not_to_boost(self):
        out = traces([], about="Vote: t.me/boost/tekhnocafe and https://t.me/boost?c=123")
        self.assertEqual(out, [("@tekhnocafe", "description", 0)])

    def test_plain_usernames_in_description_are_followed(self):
        about = ("Chats: @TelethonChat, @TelethonRussian.\n"
                 "Mail me@example.com, see t.me/x_chat or @x_chat; @abc is too short")
        self.assertEqual(traces([], about=about), [
            ("@x_chat", "description", 0),
            ("@telethonchat", "description", 0),
            ("@telethonrussian", "description", 0),
        ])

    def test_bot_usernames_are_not_chats(self):
        text = "try t.me/some_helper_bot or @AnotherBot, chat @real_chat"
        entities = [mention(text, "@AnotherBot"), mention(text, "@real_chat")]
        out = traces([msg(1, text, entities=entities)], about="bot: t.me/x_service_bot")
        self.assertEqual(out, [("@real_chat", "mention", 1)])

    def test_people(self):
        user = types.User(1, username="Alice")
        chan = types.Channel(5, "N", types.ChatPhotoEmpty(), NOW, broadcast=True, username="news")
        out = people([msg(1, sender=user), msg(2, sender=chan), msg(3, sender=None)])
        self.assertEqual(out, {"@alice"})


if __name__ == "__main__":
    unittest.main()

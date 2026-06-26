"""
forward_asmtoki  BATCH MODE  ⚡
================================
Upgrade từ v2.4: thay gửi từng msg → batch ForwardMessagesRequest.

Thay đổi so với v2.4:
  • Dùng ForwardMessagesRequest(id=[...], top_msg_id=topic) — 1 request / BATCH_SIZE msgs.
  • TokenBucket giới hạn global request rate (giống distributor_v5_batch).
  • Batch buffer tách theo (dst_entity, topic_id) → không lẫn topic.
  • Lỗi batch > 1 → tự split đôi retry để isolate id xấu.
  • FloodWait → ngủ rồi tiếp, không mất tin.
  • hide_sender=True giữ nguyên send_file / send_message như cũ (không batch được).
  • Album: gom xong mới batch — khi flush album thì push cả cụm vào buffer.
"""
import asyncio
import re
import os
import random
import time
import aiohttp
from telethon import TelegramClient
from telethon.errors import FloodWaitError, ChatForwardsRestrictedError, ChannelPrivateError
from telethon.tl.types import Message, Channel
from telethon.tl.functions.channels import CreateForumTopicRequest, GetForumTopicsRequest
from telethon.tl.functions.messages import ForwardMessagesRequest
from telethon.tl.types import InputPeerChannel, InputPeerChat, InputPeerUser

# ===== CONFIG =====
api_id   = 28030819
api_hash = "d1eb88f3a2ca33b2bba557d1dcf9c522"
phone    = "+1 414 506 7184"

STATE_FILE     = "state_v24"
TOPIC_MAP_FILE = "topicmap_v24"
# ==================

# ===== BATCH TUNING =====
BATCH_SIZE          = 50     # ids tối đa / ForwardMessagesRequest (TG cap 100)
MIN_PER_BATCH_DELAY = 1.5    # giây giữa 2 batch liên tiếp tới cùng dst+topic
GLOBAL_RATE         = 10.0   # max requests/s global
GLOBAL_BURST        = 15
SAVE_EVERY          = 50     # lưu last_id mỗi N tin forward thành công
# ========================


# ══════════════════════════════════════════════
# TOKEN BUCKET
# ══════════════════════════════════════════════
class TokenBucket:
    def __init__(self, rate: float, capacity: float):
        self.rate     = rate
        self.capacity = capacity
        self.tokens   = capacity
        self.last     = time.monotonic()
        self.lock     = asyncio.Lock()

    async def acquire(self, n: float = 1.0):
        async with self.lock:
            now     = time.monotonic()
            elapsed = now - self.last
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.last   = now
            if self.tokens >= n:
                self.tokens -= n
                return
            need = n - self.tokens
            wait = need / self.rate
            self.tokens = 0
            self.last   = now + wait
        await asyncio.sleep(wait)


# ══════════════════════════════════════════════
# STATE
# ══════════════════════════════════════════════
def load_last_id(key):
    p = f"{STATE_FILE}_{key}.txt"
    try:
        return int(open(p).read().strip()) if os.path.exists(p) else None
    except ValueError:
        return None

def save_last_id(key, mid):
    with open(f"{STATE_FILE}_{key}.txt", "w") as f:
        f.write(str(mid))

def load_topic_map(key):
    p = f"{TOPIC_MAP_FILE}_{key}.txt"
    m = {}
    if os.path.exists(p):
        for line in open(p):
            if ":" in line:
                a, b = line.strip().split(":", 1)
                try:
                    m[int(a)] = int(b)
                except ValueError:
                    pass
    return m

def save_topic_map(key, mapping):
    with open(f"{TOPIC_MAP_FILE}_{key}.txt", "w") as f:
        for a, b in mapping.items():
            f.write(f"{a}:{b}\n")


# ══════════════════════════════════════════════
# ENTITY / LINK PARSER
# ══════════════════════════════════════════════
def parse_link(raw):
    raw    = raw.strip()
    result = {"channel_raw": raw, "message_id": None, "topic_id": None}

    m = re.search(r't\.me/c/(\d+)/(\d+)/(\d+)', raw)
    if m:
        result["channel_raw"] = f"-100{m.group(1)}"
        result["topic_id"]    = int(m.group(2))
        result["message_id"]  = int(m.group(3))
        return result

    m = re.search(r't\.me/c/(\d+)/(\d+)', raw)
    if m:
        result["channel_raw"] = f"-100{m.group(1)}"
        result["message_id"]  = int(m.group(2))
        return result

    m = re.search(r't\.me/([^/]+)/(\d+)$', raw)
    if m:
        result["channel_raw"] = m.group(1)
        result["message_id"]  = int(m.group(2))
        return result

    return result

async def resolve_entity(client, raw):
    raw = raw.strip()
    try:
        return await client.get_entity(int(raw))
    except ValueError:
        return await client.get_entity(raw)

def is_forum(entity):
    return isinstance(entity, Channel) and getattr(entity, 'forum', False)

def make_key(a, b):
    return f"{a}_{b}"


# ══════════════════════════════════════════════
# TOPIC HELPERS
# ══════════════════════════════════════════════
async def preload_topics(client, entity):
    titles       = {}
    offset_topic = 0
    try:
        while True:
            r = await client(GetForumTopicsRequest(
                channel=entity, q="",
                offset_date=0, offset_id=0,
                offset_topic=offset_topic, limit=100,
            ))
            if not r.topics:
                break
            for t in r.topics:
                titles[t.id] = getattr(t, 'title', f"Topic {t.id}")
            if len(r.topics) < 100:
                break
            offset_topic = r.topics[-1].id
    except Exception as e:
        print(f"  ⚠️  Preload topics: {e}")
    return titles

async def get_or_create_topic_fast(
    client, dst_entity,
    src_topic_id, topic_map, map_key, auto_topic,
    src_titles, dst_by_title,
):
    if src_topic_id in topic_map:
        return topic_map[src_topic_id]

    title = src_titles.get(src_topic_id, f"Topic {src_topic_id}")

    if title in dst_by_title:
        tid = dst_by_title[title]
        topic_map[src_topic_id] = tid
        save_topic_map(map_key, topic_map)
        print(f"\n  ♻️  Topic '{title}': src={src_topic_id} → dst={tid}")
        return tid

    if not auto_topic:
        return None

    try:
        cr = await client(CreateForumTopicRequest(
            channel=dst_entity,
            title=title,
            random_id=int.from_bytes(os.urandom(8), "little"),
        ))
        new_id = None
        for u in cr.updates:
            if hasattr(u, 'message') and hasattr(u.message, 'action'):
                new_id = u.message.id
                break
        if new_id is None:
            for u in cr.updates:
                if hasattr(u, 'id'):
                    new_id = u.id
                    break
        if new_id:
            topic_map[src_topic_id] = new_id
            dst_by_title[title]     = new_id
            save_topic_map(map_key, topic_map)
            print(f"\n  📌 Tạo topic '{title}': src={src_topic_id} → dst={new_id}")
            return new_id
    except Exception as e:
        print(f"\n  ⚠️  Tạo topic '{title}': {e}")
    return None


# ══════════════════════════════════════════════
# BATCH FORWARD (core mới)
# ══════════════════════════════════════════════
async def batch_forward(
    client, src_peer, dst_peer,
    msg_ids: list,
    topic_id,
    bucket: TokenBucket,
    _last_ts_ref: list,   # [float] — mutable ref để track per-dst delay
):
    """
    Forward list msg_ids từ src → dst (với optional top_msg_id).
    Retry FloodWait. Lỗi khác + batch > 1 → split đôi isolate.
    Trả về (ok_ids, fail_ids).
    """
    return await _try_batch(client, src_peer, dst_peer, list(msg_ids),
                            topic_id, bucket, _last_ts_ref)

async def _try_batch(client, src_peer, dst_peer, msg_ids, topic_id, bucket, _last_ts_ref):
    if not msg_ids:
        return [], []

    while True:
        # Per-dst delay
        elapsed = time.monotonic() - _last_ts_ref[0]
        gap     = MIN_PER_BATCH_DELAY + random.uniform(0, 0.3)
        if elapsed < gap:
            await asyncio.sleep(gap - elapsed)

        await bucket.acquire(1)
        _last_ts_ref[0] = time.monotonic()

        kwargs = dict(
            from_peer=src_peer,
            id=list(msg_ids),
            random_id=[random.randint(-(1 << 63), (1 << 63) - 1) for _ in msg_ids],
            to_peer=dst_peer,
            drop_author=False,
            drop_media_captions=False,
            noforwards=False,
        )
        if topic_id:
            kwargs["top_msg_id"] = topic_id

        try:
            await client(ForwardMessagesRequest(**kwargs))
            return list(msg_ids), []

        except FloodWaitError as e:
            mins, secs = divmod(e.seconds, 60)
            ws = f"{mins}m{secs:02d}s" if mins else f"{e.seconds}s"
            print(f"\n  ⏳ FloodWait {ws} (batch={len(msg_ids)}) → chờ…")
            await asyncio.sleep(e.seconds + 2)
            continue

        except (ChatForwardsRestrictedError, ChannelPrivateError) as e:
            print(f"\n  ❌ {type(e).__name__} → cả batch fail ({len(msg_ids)} ids)")
            return [], list(msg_ids)

        except Exception as e:
            if len(msg_ids) > 1:
                print(f"\n  ⚠️  batch={len(msg_ids)} lỗi ({type(e).__name__}) → split đôi retry")
                mid = len(msg_ids) // 2
                lok, lf = await _try_batch(client, src_peer, dst_peer,
                                           msg_ids[:mid], topic_id, bucket, _last_ts_ref)
                rok, rf = await _try_batch(client, src_peer, dst_peer,
                                           msg_ids[mid:], topic_id, bucket, _last_ts_ref)
                return lok + rok, lf + rf
            print(f"\n  ❌ id={msg_ids[0]} fail: {type(e).__name__}: {str(e)[:100]}")
            return [], list(msg_ids)


# ══════════════════════════════════════════════
# SEND (hide_sender path — không batch được)
# ══════════════════════════════════════════════
async def send_msgs_hidden(client, msgs, dst_entity, dst_topic):
    """Dùng khi hide_sender=True — phải re-upload media, không forward."""
    if not msgs:
        return
    try:
        media_list = [m.media for m in msgs if m.media]
        caption    = next((m.text for m in msgs if m.text), None)
        kw = {"reply_to": dst_topic} if dst_topic else {}
        if media_list:
            await client.send_file(
                dst_entity,
                file=media_list if len(media_list) > 1 else media_list[0],
                caption=caption, **kw,
            )
        elif caption:
            await client.send_message(dst_entity, caption, **kw)
    except FloodWaitError as e:
        print(f"\n  ⏳ FloodWait {e.seconds}s (hidden)…")
        await asyncio.sleep(e.seconds + 2)
        await send_msgs_hidden(client, msgs, dst_entity, dst_topic)


# ══════════════════════════════════════════════
# WEBHOOK
# ══════════════════════════════════════════════
async def notify_webhook(webhook_url, payload: dict):
    if not webhook_url:
        return
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                webhook_url, json=payload,
                timeout=aiohttp.ClientTimeout(total=10)
            ) as resp:
                if resp.status == 200:
                    print(f"\n  🔔 Webhook OK ({resp.status})")
                else:
                    print(f"\n  ⚠️  Webhook status {resp.status}")
    except Exception as e:
        print(f"\n  ⚠️  Webhook lỗi: {e}")


# ══════════════════════════════════════════════
# INPUT HELPERS
# ══════════════════════════════════════════════
def ask(prompt, default=None):
    val = input(prompt).strip()
    return val if val else default

def yn(prompt, default="n"):
    return ask(prompt + f" (y/n, Enter={default}): ", default).lower() == "y"

def sep():
    print("─" * 52)


# ══════════════════════════════════════════════
# CONFIG INPUT
# ══════════════════════════════════════════════
def input_config(webhook_url_default=""):
    print()
    sep()
    print("  ⚙️   CẤU HÌNH PHIÊN MỚI")
    sep()

    src_raw = ask("📥 Kênh NGUỒN (ID / username / link msg): ")
    dst_raw = ask("📤 Kênh ĐÍCH   (ID / username / link): ")

    parsed = parse_link(src_raw)

    force_topic_id = parsed.get("topic_id")
    start_msg_id   = parsed.get("message_id")

    if not force_topic_id and not start_msg_id:
        sl = ask("🔗 Link tin nhắn bắt đầu (Enter = bỏ qua): ", "")
        if sl:
            p2 = parse_link(sl)
            start_msg_id = p2.get("message_id")

    print("\n📌 Filter nội dung:")
    print("  1. Tất cả   2. Chỉ media   3. Chỉ video   4. Chỉ ảnh")
    fc = ask("Lựa chọn [1-4, Enter=1]: ", "1")
    only_filter = {"1": "all", "2": "media", "3": "video", "4": "photo"}.get(fc, "all")

    hide_sender = yn("\n🙈 Ẩn tên người gửi?")

    webhook_url = ask(
        f"\n🔔 Webhook URL khi xong (Enter=bỏ qua)"
        f"{' [' + webhook_url_default[:30] + '...]' if webhook_url_default else ''}: ",
        webhook_url_default,
    )

    return {
        "src_raw"        : parsed["channel_raw"],
        "dst_raw"        : dst_raw,
        "start_msg_id"   : start_msg_id,
        "force_topic_id" : force_topic_id,
        "only_filter"    : only_filter,
        "hide_sender"    : hide_sender,
        "webhook_url"    : webhook_url,
    }


# ══════════════════════════════════════════════
# FORWARD SESSION
# ══════════════════════════════════════════════
async def run_session(client, cfg):
    src_raw        = cfg["src_raw"]
    dst_raw        = cfg["dst_raw"]
    start_msg_id   = cfg["start_msg_id"]
    force_topic_id = cfg["force_topic_id"]
    only_filter    = cfg["only_filter"]
    hide_sender    = cfg["hide_sender"]
    webhook_url    = cfg["webhook_url"]

    sep()
    print("  🚀 BẮT ĐẦU PHIÊN FORWARD  (BATCH MODE ⚡)")
    sep()

    try:
        src_entity = await resolve_entity(client, src_raw)
        dst_entity = await resolve_entity(client, dst_raw)
    except Exception as e:
        print(f"  ❌ Không tìm thấy kênh: {e}")
        return

    print(f"  SOURCE: {getattr(src_entity, 'title', src_entity.id)}")
    print(f"  DEST  : {getattr(dst_entity, 'title', dst_entity.id)}")

    src_peer = await client.get_input_entity(src_entity)
    dst_peer = await client.get_input_entity(dst_entity)

    key        = make_key(src_entity.id, dst_entity.id)
    src_forum  = is_forum(src_entity)
    dst_forum  = is_forum(dst_entity)
    use_topics = src_forum and dst_forum

    topic_map    = {}
    src_titles   = {}
    dst_by_title = {}
    auto_topic   = False

    filter_topic_id = None

    if src_forum and force_topic_id:
        print(f"\n  🗂  Link có topic ID={force_topic_id}")
        print("  Chọn chế độ forward:")
        print("    1. Chỉ msg trong topic đó")
        print("    2. Từ msg đó trở đi, không phân biệt topic")
        mode_c = ask("  Lựa chọn [1/2, Enter=1]: ", "1")
        if mode_c == "1":
            filter_topic_id = force_topic_id
            print(f"  ✅ Sẽ lọc đúng topic {force_topic_id}")
        else:
            print(f"  ✅ Forward tất cả từ msg {start_msg_id} trở đi")

    if use_topics:
        auto_topic = yn("\n  🗂  Auto tạo topic ở kênh đích nếu chưa có?")
        topic_map  = load_topic_map(key)
        print("  📋 Preload topics…", end="", flush=True)
        src_titles   = await preload_topics(client, src_entity)
        dst_by_title = {v: k for k, v in (await preload_topics(client, dst_entity)).items()}
        print(f" src={len(src_titles)}, dst={len(dst_by_title)}")
    elif src_forum:
        print("  ℹ️  Nguồn là Forum, đích không phải → bỏ topic mapping.")

    last_id = load_last_id(key)
    if last_id:
        start_msg_id = max(start_msg_id or 0, last_id)
        print(f"  ♻️  Resume từ ID: {start_msg_id + 1}")

    min_id = (start_msg_id - 1) if start_msg_id else 0

    print(f"\n  Filter={only_filter} | Ẩn={hide_sender} | Topics={use_topics}"
          f" | BATCH={BATCH_SIZE}")
    print("  📥 Đang forward…\n")

    # ── Batch buffer ─────────────────────────────────────────────
    # key: (dst_peer_id, topic_id) → list of msg_id
    # Khi batch đầy hoặc topic thay đổi → flush
    bucket    = TokenBucket(GLOBAL_RATE, GLOBAL_BURST)
    last_ts   = [0.0]   # mutable ref cho _try_batch

    batch_buf: dict = {}   # (topic_key) → list[int msg_id]

    # Stats
    count       = 0
    last_id_buf = 0
    stats       = {"ok": 0, "fail": 0, "album": 0, "flood_wait": 0, "errors": 0}

    # Album buffer
    pending_album = []
    pending_gid   = None
    pending_topic = None

    # ── flush 1 topic bucket ─────────────────────────────────────
    async def flush_bucket(topic_key, force=False):
        nonlocal count, last_id_buf
        buf = batch_buf.get(topic_key)
        if not buf:
            return
        if not force and len(buf) < BATCH_SIZE:
            return   # chưa đủ, đợi thêm (trừ khi force)

        # Lấy hết ra rồi xóa
        ids = list(buf)
        batch_buf[topic_key] = []

        t_id = topic_key  # topic_key == topic_id or None

        if hide_sender:
            # hide_sender: phải fetch msg rồi re-upload
            msgs = await client.get_messages(src_entity, ids=ids)
            msgs = [m for m in msgs if m is not None]
            if msgs:
                try:
                    await send_msgs_hidden(client, msgs, dst_entity, t_id)
                    count += len(msgs)
                    stats["ok"] += len(msgs)
                    last_id_buf = max(m.id for m in msgs)
                except Exception as e:
                    stats["errors"] += len(msgs)
                    print(f"\n  ⚠️  hidden batch {len(msgs)} fail: {e}")
        else:
            ok_ids, fail_ids = await batch_forward(
                client, src_peer, dst_peer,
                ids, t_id, bucket, last_ts,
            )
            count       += len(ok_ids)
            stats["ok"] += len(ok_ids)
            if ok_ids:
                last_id_buf = max(ok_ids)
            if fail_ids:
                stats["fail"] += len(fail_ids)
                print(f"\n  ❌ fail {len(fail_ids)} ids: {fail_ids[:5]}…")

        n = len(ids)
        t_tag = f" topic={t_id}" if t_id else ""
        print(f"  ➡️  [{count}] batch×{n}{t_tag}                  ", end="\r")

        if count % SAVE_EVERY < n and last_id_buf:
            save_last_id(key, last_id_buf)

    async def flush_all_buckets():
        for tk in list(batch_buf.keys()):
            if batch_buf.get(tk):
                await flush_bucket(tk, force=True)

    # ── push msg vào bucket ──────────────────────────────────────
    async def push(msg_id: int, topic_id):
        t_key = topic_id  # None or int
        if t_key not in batch_buf:
            batch_buf[t_key] = []
        batch_buf[t_key].append(msg_id)
        if len(batch_buf[t_key]) >= BATCH_SIZE:
            await flush_bucket(t_key, force=True)

    # ── Album helpers ────────────────────────────────────────────
    def filter_album(arr):
        if only_filter == "all":
            return arr
        return [m for m in arr if
                (only_filter == "media" and m.media) or
                (only_filter == "video" and m.video) or
                (only_filter == "photo" and m.photo)]

    async def flush_album():
        nonlocal pending_album, pending_gid, pending_topic
        if not pending_album:
            return
        album  = filter_album(pending_album)
        gid    = pending_gid
        t_id   = pending_topic
        pending_album = []
        pending_gid   = None
        pending_topic = None
        if not album:
            return
        stats["album"] += 1
        for m in album:
            await push(m.id, t_id)

    # ── ITERATE messages ─────────────────────────────────────────
    err_streak = 0

    async for msg in client.iter_messages(src_entity, min_id=min_id, reverse=True):
        if not isinstance(msg, Message):
            continue

        if only_filter == "media"  and not msg.media: continue
        if only_filter == "video"  and not msg.video: continue
        if only_filter == "photo"  and not msg.photo: continue

        if filter_topic_id is not None:
            rt      = getattr(msg, 'reply_to', None)
            msg_top = (getattr(rt, 'reply_to_top_id', None)
                       or getattr(rt, 'reply_to_msg_id', None))
            if msg_top != filter_topic_id and msg.id != filter_topic_id:
                last_id_buf = msg.id
                continue

        # ── Topic resolve ─────────────────────────────────────
        dst_topic = None
        if use_topics:
            rt      = getattr(msg, 'reply_to', None)
            src_top = (getattr(rt, 'reply_to_top_id', None)
                       or getattr(rt, 'reply_to_msg_id', None))
            if src_top:
                try:
                    dst_topic = await get_or_create_topic_fast(
                        client, dst_entity,
                        src_top, topic_map, key, auto_topic,
                        src_titles, dst_by_title,
                    )
                except Exception as e:
                    print(f"\n  ⚠️  topic resolve id={msg.id}: {e}")

        try:
            if msg.grouped_id:
                if pending_gid is not None and msg.grouped_id != pending_gid:
                    await flush_album()
                pending_gid   = msg.grouped_id
                pending_topic = dst_topic
                pending_album.append(msg)
            else:
                if pending_album:
                    await flush_album()
                await push(msg.id, dst_topic)

            err_streak = 0

        except FloodWaitError as e:
            stats["flood_wait"] += 1
            print(f"\n  ⏳ FloodWait {e.seconds}s")
            await asyncio.sleep(e.seconds + 2)

        except Exception as e:
            err_streak  += 1
            stats["errors"] += 1
            print(f"\n  ⚠️  id={msg.id}: {e}")
            if last_id_buf > 1:
                save_last_id(key, last_id_buf)
            if err_streak >= 20:
                print("  ⚠️  20 lỗi liên tiếp — kiểm tra kết nối/quyền!")
                err_streak = 0
            await asyncio.sleep(1)

    # ── Flush album + bucket còn lại ─────────────────────────────
    if pending_album:
        await flush_album()
    await flush_all_buckets()

    if last_id_buf:
        save_last_id(key, last_id_buf)

    # ── Tóm tắt ──────────────────────────────────────────────────
    print(f"\n")
    sep()
    print(f"  🎉 HOÀN THÀNH!  (BATCH MODE ⚡)")
    print(f"  📊 Tổng forward : {stats['ok']} tin OK")
    print(f"      Fail        : {stats['fail']}")
    print(f"      Album       : {stats['album']} nhóm")
    print(f"      FloodWait   : {stats['flood_wait']} lần")
    print(f"      Lỗi khác    : {stats['errors']}")
    sep()

    if webhook_url:
        await notify_webhook(webhook_url, {
            "event"       : "forward_done",
            "source"      : src_raw,
            "destination" : dst_raw,
            "total_ok"    : stats["ok"],
            "fail"        : stats["fail"],
            "albums"      : stats["album"],
            "errors"      : stats["errors"],
        })


# ══════════════════════════════════════════════
# MAIN LOOP
# ══════════════════════════════════════════════
async def main():
    print("╔══════════════════════════════════════════════════╗")
    print("║   Telegram Forwarder  v3.0  BATCH MODE  ⚡       ║")
    print("╚══════════════════════════════════════════════════╝")

    client = TelegramClient("session_v24", api_id, api_hash)
    await client.start(phone=phone)
    print("✅ Đã đăng nhập\n")

    webhook_url_last = ""

    while True:
        cfg = input_config(webhook_url_default=webhook_url_last)
        webhook_url_last = cfg["webhook_url"]

        await run_session(client, cfg)

        print()
        again = ask("🔄 Tiếp tục phiên mới? (y/n, Enter=n): ", "n").lower()
        if again != "y":
            break

    print("\n👋 Tạm biệt!")
    await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())

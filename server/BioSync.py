# -*- coding: utf-8 -*-
# meta developer: @custom_hikka_mods
# scope: hikka_only
"""BioSync — синхронизирует статус, сохранённую музыку (с аудио) и последний пост канала в GitHub Gist."""

import asyncio
import base64
import hashlib
import json
import logging
import os
import re
import struct
import time
from datetime import datetime, timezone, timedelta

from hikkatl.tl import TLRequest, TLObject, types
from hikkatl.tl.functions.users import GetFullUserRequest
from hikkatl.tl.alltlobjects import tlobjects
from .. import loader

CONFIG_PATH = "/opt/hikka/biosync/config.json"
STATE_PATH = "/opt/hikka/biosync/state.json"
AUDIO_CACHE_PATH = "/opt/hikka/biosync/uploaded_audio.json"
DEBUG_PATH = "/opt/hikka/biosync/debug.log"

logger = logging.getLogger(__name__)


class SavedMusic(TLObject):
    CONSTRUCTOR_ID = 0x34a2f297
    SUBCLASS_OF_ID = 0xf413019f

    def __init__(self, count, documents):
        self.count = count
        self.documents = documents

    @classmethod
    def from_reader(cls, reader):
        count = reader.read_int()
        reader.read_int()
        n = reader.read_int()
        docs = [reader.tgread_object() for _ in range(n)]
        return cls(count=count, documents=docs)


class SavedMusicNotModified(TLObject):
    CONSTRUCTOR_ID = 0xe3878aa4
    SUBCLASS_OF_ID = 0xf413019f

    def __init__(self, count):
        self.count = count

    @classmethod
    def from_reader(cls, reader):
        return cls(count=reader.read_int())


class GetSavedMusicRequest(TLRequest):
    CONSTRUCTOR_ID = 0x788d7fe3
    SUBCLASS_OF_ID = 0xf413019f

    def __init__(self, id, offset=0, limit=10, hash=0):
        self.id = id
        self.offset = offset
        self.limit = limit
        self.hash = hash

    def _bytes(self):
        return b"".join([
            struct.pack("<I", self.CONSTRUCTOR_ID),
            self.id._bytes(),
            struct.pack("<iiq", self.offset, self.limit, self.hash),
        ])


tlobjects[0x34a2f297] = SavedMusic
tlobjects[0xe3878aa4] = SavedMusicNotModified


def _b64_jpeg(raw_bytes):
    if not raw_bytes:
        return ""
    return "data:image/jpeg;base64," + base64.b64encode(raw_bytes).decode("ascii")


def _fmt_status(user):
    st = getattr(user, "status", None)
    if isinstance(st, types.UserStatusOnline):
        return "online", "в сети"
    if isinstance(st, types.UserStatusRecently):
        return "recently", "был(а) недавно"
    if isinstance(st, types.UserStatusOffline):
        was = getattr(st, "was_online", None)
        if was:
            dt = was.astimezone(timezone(timedelta(hours=5)))
            return "offline", f"был(а) в {dt.strftime('%H:%M')}"
        return "offline", "не в сети"
    if isinstance(st, types.UserStatusLastWeek):
        return "offline", "был(а) на этой неделе"
    return "recently", "скрытый статус"


@loader.tds
class BioSyncMod(loader.Module):
    """Экспортирует статус, музыку профиля (включая аудио) и последний пост канала."""

    strings = {"name": "BioSync"}

    async def client_ready(self, client, db):
        self._client = client
        self._last_hash = ""
        self._user_avatar_b64 = ""
        self._ch_avatar_b64 = ""
        self._cached_covers = {}
        self._uploaded_audio = {}
        self._tt_cache = None
        os.makedirs(os.path.dirname(CONFIG_PATH), exist_ok=True)
        if os.path.exists(AUDIO_CACHE_PATH):
            try:
                with open(AUDIO_CACHE_PATH, "r", encoding="utf-8") as f:
                    self._uploaded_audio = json.load(f)
            except Exception:
                self._uploaded_audio = {}
        self._task = asyncio.create_task(self._loop())
        logger.info("BioSync: started")

    async def on_unload(self):
        t = getattr(self, "_task", None)
        if t:
            t.cancel()

    def _dlog(self, msg):
        try:
            with open(DEBUG_PATH, "a", encoding="utf-8") as f:
                f.write(f"{datetime.now().isoformat(timespec='seconds')} {msg}\n")
        except Exception:
            pass

    async def _loop(self):
        await asyncio.sleep(3)
        tick = 0
        while True:
            try:
                await self._sync_once(refresh_avatars=(tick % 20 == 0))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._dlog(f"loop_err={e!r}")
                logger.exception("BioSync: loop error")
            tick += 1
            await asyncio.sleep(45)

    async def _resolve_channel(self, channel_id):
        for candidate in (int(f"-100{channel_id}"), types.PeerChannel(channel_id), channel_id):
            try:
                return await self._client.get_entity(candidate)
            except Exception:
                pass
        async for d in self._client.iter_dialogs(limit=120):
            if getattr(d.entity, "id", None) == channel_id:
                return d.entity
        return None

    async def _ensure_audio_uploaded(self, doc, cfg):
        audio_gist_id = cfg.get("audio_gist_id")
        if not audio_gist_id:
            return ""
        doc_id = str(getattr(doc, "id", ""))
        if not doc_id:
            return ""
        if doc_id in self._uploaded_audio:
            return self._uploaded_audio[doc_id]

        size = getattr(doc, "size", 0) or 0
        if size <= 0 or size > 15 * 1024 * 1024:
            self._dlog(f"audio_skip_size doc={doc_id} size={size}")
            return ""

        mime = getattr(doc, "mime_type", None) or "audio/mpeg"
        raw = await self._client.download_media(doc, file=bytes)
        if not raw:
            return ""
        fname = f"track_{doc_id}.txt"
        data_uri = f"data:{mime};base64," + base64.b64encode(raw).decode("ascii")
        res = await self._patch_gist(audio_gist_id, cfg["token"], {fname: {"content": data_uri}})
        if res:
            raw_url = (
                res.get("files", {}).get(fname, {}).get("raw_url")
                or f"https://gist.githubusercontent.com/mau836278284-boop/{audio_gist_id}/raw/{fname}"
            )
            self._uploaded_audio[doc_id] = raw_url
            with open(AUDIO_CACHE_PATH, "w", encoding="utf-8") as f:
                json.dump(self._uploaded_audio, f, ensure_ascii=False, indent=2)
            self._dlog(f"audio_uploaded doc={doc_id} bytes={len(raw)} url={raw_url}")
            return raw_url
        return ""

    async def _fetch_tiktok(self):
        now = time.time()
        cache = self._tt_cache
        if cache and (now - cache["ts"] < 600):
            return cache["data"]
        tiktok_user = "wwwwwxz6967"
        empty = {"handle": tiktok_user, "profileUrl": f"https://www.tiktok.com/@{tiktok_user}", "videos": []}
        try:
            proc = await asyncio.create_subprocess_exec(
                "curl", "-sS", "--compressed", "-L", "-m", "20",
                "-A", "Mozilla/5.0 (Linux; Android 16) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36",
                "-H", "Accept-Language: ru-RU,ru;q=0.9,en;q=0.8",
                f"https://www.tiktok.com/embed/@{tiktok_user}",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, err = await proc.communicate()
            html = out.decode("utf-8", "ignore")
            m = re.search(r'<script id="__FRONTITY_CONNECT_STATE__"[^>]*>(.*?)</script>', html, re.S)
            if not m:
                raise ValueError(f"no state len={len(html)}")
            state = json.loads(m.group(1))
            src = (state.get("source") or {}).get("data") or {}
            key = next((k for k in src if k.startswith("/embed/@")), None)
            raw_videos = (src.get(key) or {}).get("videoList") if key else None
            if not raw_videos:
                raise ValueError("empty videoList")
            videos = []
            for v in raw_videos:
                vid = str(v.get("id") or "")
                if not vid:
                    continue
                desc = " ".join((v.get("desc") or "").split())
                if len(desc) > 140:
                    desc = desc[:139] + "…"
                videos.append({
                    "id": vid,
                    "desc": desc,
                    "coverUrl": v.get("coverUrl") or "",
                    "playCount": int(v.get("playCount") or 0),
                    "url": f"https://www.tiktok.com/@{tiktok_user}/video/{vid}",
                })
            data = {"handle": tiktok_user, "profileUrl": f"https://www.tiktok.com/@{tiktok_user}", "videos": videos}
            self._tt_cache = {"ts": now, "data": data}
            self._dlog(f"tiktok fetched videos={len(videos)}")
            return data
        except Exception as e:
            self._dlog(f"tiktok_err={e!r}")
            if cache:
                return cache["data"]
            return empty

    async def _extract_tracks(self, cfg, ch_entity):
        tracks = []
        try:
            res = await self._client(GetSavedMusicRequest(id=types.InputUserSelf(), offset=0, limit=10, hash=0))
            docs = getattr(res, "documents", None) or []
            for doc in docs:
                parsed = await self._parse_audio_doc(doc, cfg)
                if parsed:
                    tracks.append(parsed)
        except Exception as e:
            self._dlog(f"saved_music_err={e!r}")

        if not tracks:
            for target in (ch_entity, "me"):
                if not target:
                    continue
                try:
                    msgs = await self._client.get_messages(target, limit=10)
                    for m in msgs:
                        doc = getattr(m, "document", None)
                        if doc:
                            parsed = await self._parse_audio_doc(doc, cfg)
                            if parsed:
                                tracks.append(parsed)
                except Exception as e:
                    self._dlog(f"audio_fallback_err={e!r}")
        return tracks

    async def _parse_audio_doc(self, doc, cfg):
        attrs = getattr(doc, "attributes", None) or []
        audio_attr = None
        for a in attrs:
            if isinstance(a, types.DocumentAttributeAudio) and not getattr(a, "voice", False):
                audio_attr = a
                break
        if not audio_attr:
            return None

        title = (getattr(audio_attr, "title", None) or "").strip()
        performer = (getattr(audio_attr, "performer", None) or "").strip()
        if not title:
            for a in attrs:
                if isinstance(a, types.DocumentAttributeFilename):
                    title = os.path.splitext(a.file_name)[0]
                    break
        if not title:
            title = "Audio Track"

        doc_id = str(getattr(doc, "id", ""))
        cover_b64 = self._cached_covers.get(doc_id, "")
        if not cover_b64 and getattr(doc, "thumbs", None):
            try:
                raw = await self._client.download_media(doc, thumb=-1, file=bytes)
                if raw:
                    cover_b64 = _b64_jpeg(raw)
                    self._cached_covers[doc_id] = cover_b64
            except Exception as e:
                self._dlog(f"thumb_err={e!r}")

        audio_feed_url = await self._ensure_audio_uploaded(doc, cfg)

        return {
            "id": doc_id,
            "title": title,
            "artist": performer or "Telegram Audio",
            "durationSec": int(getattr(audio_attr, "duration", 0) or 180),
            "coverUrl": cover_b64,
            "audioFeedUrl": audio_feed_url,
        }

    async def _sync_once(self, refresh_avatars=False):
        if not os.path.exists(CONFIG_PATH):
            return
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            cfg = json.load(f)

        me = await self._client.get_me()
        full = await self._client(GetFullUserRequest(types.InputUserSelf()))
        full_user = getattr(full, "full_user", full)
        st_state, st_label = _fmt_status(me)

        if refresh_avatars or not self._user_avatar_b64:
            try:
                raw_av = await self._client.download_profile_photo(me, file=bytes, download_big=False)
                if raw_av:
                    self._user_avatar_b64 = _b64_jpeg(raw_av)
            except Exception as e:
                self._dlog(f"user_av_err={e!r}")

        ch_id = int(cfg.get("channel_id", 5722163007))
        ch = await self._resolve_channel(ch_id)
        ch_data = {
            "id": ch_id,
            "title": "Канал",
            "url": f"tg://chat?id={ch_id}",
            "avatarUrl": self._ch_avatar_b64,
            "lastPostText": "Нет постов",
            "lastPostDate": "",
        }
        if ch:
            ch_title = getattr(ch, "title", None) or "Канал"
            ch_uname = getattr(ch, "username", None) or ""
            ch_data["title"] = ch_title
            if refresh_avatars or not self._ch_avatar_b64:
                try:
                    raw_ch_av = await self._client.download_profile_photo(ch, file=bytes, download_big=False)
                    if raw_ch_av:
                        self._ch_avatar_b64 = _b64_jpeg(raw_ch_av)
                except Exception as e:
                    self._dlog(f"ch_av_err={e!r}")
            ch_data["avatarUrl"] = self._ch_avatar_b64
            try:
                msgs = await self._client.get_messages(ch, limit=1)
                if msgs:
                    m = msgs[0]
                    txt = (m.message or "").strip()
                    if not txt:
                        if m.photo:
                            txt = "[Фото в канале]"
                        elif m.video:
                            txt = "[Видео в канале]"
                        elif m.audio:
                            txt = "[Аудио в канале]"
                        else:
                            txt = "[Новый пост в канале]"
                    dt = m.date.astimezone(timezone(timedelta(hours=5)))
                    ch_data["lastPostText"] = txt[:240]
                    ch_data["lastPostDate"] = dt.strftime("%d.%m %H:%M")
                    ch_data["url"] = (
                        f"https://t.me/{ch_uname}/{m.id}"
                        if ch_uname
                        else f"tg://privatepost?channel={ch_id}&post={m.id}"
                    )
            except Exception as e:
                self._dlog(f"ch_msg_err={e!r}")

        tracks = await self._extract_tracks(cfg, ch)
        music_data = tracks[0] if tracks else None
        tiktok_data = await self._fetch_tiktok()

        display_name = " ".join(x for x in (me.first_name, me.last_name) if x).strip() or "cyro_aki"
        payload = {
            "user": {
                "id": me.id,
                "displayName": display_name,
                "handle": f"@{me.username}" if me.username else f"id {me.id}",
                "bio": (getattr(full_user, "about", None) or "").strip(),
                "statusState": st_state,
                "statusLabel": st_label,
                "avatarUrl": self._user_avatar_b64,
            },
            "music": music_data,
            "tracks": tracks,
            "channel": ch_data,
            "tiktok": tiktok_data,
        }

        core_json = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        h = hashlib.sha256(core_json.encode("utf-8")).hexdigest()
        payload["updatedAt"] = datetime.now(timezone(timedelta(hours=5))).isoformat(timespec="seconds")

        with open(STATE_PATH, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False)

        if h != self._last_hash:
            await self._patch_gist(cfg["gist_id"], cfg["token"], {
                "bio_state.json": {"content": json.dumps(payload, ensure_ascii=False)}
            })
            self._last_hash = h
            self._dlog(f"pushed hash={h[:8]} status={st_label} tracks={len(tracks)} ch={ch_data['title']} tt={len(tiktok_data.get('videos') or [])}")

    async def _patch_gist(self, gist_id, token, files_obj):
        tmp_path = f"/opt/hikka/biosync/patch_{gist_id}.json"
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump({"files": files_obj}, f, ensure_ascii=False)
            proc = await asyncio.create_subprocess_exec(
                "curl", "-sS", "-X", "PATCH",
                "--resolve", "api.github.com:443:140.82.121.6",
                "-H", f"Authorization: token {token}",
                "-H", "Accept: application/vnd.github+json",
                "-H", "User-Agent: BioSync",
                "-H", "Content-Type: application/json",
                "--data-binary", f"@{tmp_path}",
                f"https://api.github.com/gists/{gist_id}",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, err = await proc.communicate()
            if proc.returncode != 0:
                self._dlog(f"gist_curl_err rc={proc.returncode} {err.decode('utf-8', 'ignore')[:200]}")
                return None
            return json.loads(out.decode("utf-8", "ignore") or "{}")
        except Exception as e:
            self._dlog(f"gist_patch_exc={e!r}")
            return None
        finally:
            try:
                os.remove(tmp_path)
            except FileNotFoundError:
                pass

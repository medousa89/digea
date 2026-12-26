#!/usr/bin/env python3
"""Combined DIGEA + MagentaTV XMLTV generator.

Parallel fetching is used for daily schedules and for both providers.
The XMLTV output format and provider-specific parsing are kept compatible
with the original repository implementation.
"""
from __future__ import annotations
import argparse
import logging
import os
import re
import tempfile
import time
import unicodedata
import xml.etree.ElementTree as ET
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

import requests
BASE_URL = "https://www.digea.gr"
API_CHANNELS = BASE_URL + "/el/api/epg/get-channels"
API_EVENTS = BASE_URL + "/el/api/epg/get-events"

MAGENTA_BASE_URL = "https://www.magentatv.gr"
MAGENTA_API = MAGENTA_BASE_URL + "/api/channels/schedule"

ATHENS = ZoneInfo("Europe/Athens")
UTC = timezone.utc
DEFAULT_OUTPUT = "epg.xml"
# Four concurrent day requests per provider; both providers run concurrently.
DAY_WORKERS = 4
LOG = logging.getLogger("epg")

def make_session(referer: str) -> requests.Session:
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (compatible; CombinedXMLTV/1.0)",
        "Accept": "application/json, text/plain, */*",
        "Referer": referer,
        "Connection": "keep-alive",
    })
    adapter = requests.adapters.HTTPAdapter(
        pool_connections=DAY_WORKERS,
        pool_maxsize=DAY_WORKERS,
        max_retries=0,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

def extract_list(data: Any, *keys: str) -> list:
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in keys:
            if isinstance(data.get(key), list):
                return data[key]
    raise ValueError("Unexpected API response structure")

def request_json(
    session: requests.Session,
    method: str,
    url: str,
    *,
    params: dict | None = None,
    data: dict | None = None,
    retries: int = 3,
    delay: float = 2.0,
) -> Any:
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            response = session.request(
                method, url, params=params, data=data, timeout=(15, 45)
            )
            response.raise_for_status()
            if not response.text.strip():
                raise ValueError(f"Empty response from {url}")
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < retries:
                wait = delay * attempt
                LOG.warning(
                    "Request failed (%s/%s): %s; retrying in %ss",
                    attempt, retries, exc, wait,
                )
                time.sleep(wait)
    raise RuntimeError(
        f"Unable to retrieve JSON from {url}: {last_error}"
    ) from last_error

def channel_name_to_latin(value: Any) -> str:
    greek = {
        "α": "a", "β": "v", "γ": "g", "δ": "d", "ε": "e",
        "ζ": "z", "η": "i", "θ": "th", "ι": "i", "κ": "k",
        "λ": "l", "μ": "m", "ν": "n", "ξ": "x", "ο": "o",
        "π": "p", "ρ": "r", "σ": "s", "ς": "s", "τ": "t",
        "υ": "y", "φ": "f", "χ": "ch", "ψ": "ps", "ω": "o",
    }
    text = unicodedata.normalize("NFD", str(value).lower())
    text = "".join(c for c in text if unicodedata.category(c) != "Mn")
    text = "".join(greek.get(c, c) for c in text)
    text = re.sub(r"[^a-z0-9]+", ".", text).strip(".")
    return text.upper() or "CHANNEL"

def build_channel_id_map(channels: list[dict]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    used: set[str] = set()
    for channel in channels:
        original = str(channel["id"])
        latin = channel_name_to_latin(channel.get("name") or original)
        if latin in used:
            latin = f"{latin}_{original}"
        mapping[original] = latin
        used.add(latin)
    return mapping

def parse_datetime(value: Any, *, naive_tz=ATHENS) -> datetime:
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=naive_tz)
    return dt.astimezone(ATHENS)

def xmltv_time(value: Any, *, naive_tz=ATHENS) -> str:
    return parse_datetime(value, naive_tz=naive_tz).strftime("%Y%m%d%H%M%S %z")

def _fetch_digea_day(offset: int, today) -> list[dict]:
    day = today + timedelta(days=offset)
    date_text = day.strftime("%Y-%m-%d")
    session = make_session(BASE_URL + "/")
    try:
        data = request_json(
            session,
            "POST",
            API_EVENTS,
            data={"action": "get_events", "date": date_text},
        )
        events = extract_list(data, "data", "events", "results")
        LOG.info("DIGEA %s: %s events", date_text, len(events))
        return events
    finally:
        session.close()

def fetch_digea(days: int) -> tuple[list[dict], list[dict]]:
    # Fetch channel metadata once.
    session = make_session(BASE_URL + "/")
    try:
        channel_data = request_json(session, "GET", API_CHANNELS)
    finally:
        session.close()
    channels = extract_list(channel_data, "data", "channels", "results")
    unique: dict[str, dict] = {}
    for channel in channels:
        if channel.get("id") is not None:
            unique[str(channel["id"])] = channel
    channels = list(unique.values())

    if not channels:
        raise RuntimeError("DIGEA returned no channels")
    today = datetime.now(ATHENS).date()
    with ThreadPoolExecutor(max_workers=min(DAY_WORKERS, days)) as pool:
        daily_events = list(pool.map(
            lambda offset: _fetch_digea_day(offset, today),
            range(days),
        ))
    all_events: dict[tuple[str, str], dict] = {}
    for events in daily_events:
        for index, event in enumerate(events):
            event_id = event.get("event_id")
            # A timestamp fallback avoids collisions when event_id is absent.
            fallback = (
                event.get("actual_time"),
                event.get("end_time"),
                event.get("title"),
                index,
            )
            key = (
                str(event.get("channel_id")),
                str(event_id if event_id is not None else fallback),
            )
            all_events[key] = event
    return channels, list(all_events.values())


def _fetch_magenta_day(offset: int, utc_today) -> list[dict]:
    day = utc_today + timedelta(days=offset)
    start = datetime.combine(day, dt_time.min, tzinfo=UTC)
    end = datetime.combine(day, dt_time(23, 59, 59), tzinfo=UTC)
    params = {
        "locale": "el",
        "from": int(start.timestamp()),
        "to": int(end.timestamp()),
    }
    session = make_session(MAGENTA_BASE_URL + "/")
    try:
        data = request_json(
            session,
            "GET",
            MAGENTA_API,
            params=params,
            retries=5,
            delay=3,
        )
    finally:
        session.close()
    stripes = data.get("stripes") if isinstance(data, dict) else None
    raw_channels = stripes.get("channels") if isinstance(stripes, dict) else None
    if not isinstance(raw_channels, list):
        raise ValueError(
            f"MagentaTV response has no stripes.channels list for {day}"
        )
    programme_count = sum(
        len(ch.get("items") or [])
        for ch in raw_channels
        if isinstance(ch, dict) and ch.get("type") == "channel"
    )
    LOG.info(
        "MagentaTV %s: %s channels, %s programmes",
        day.isoformat(), len(raw_channels), programme_count,
    )
    return raw_channels

def fetch_magenta(days: int) -> list[dict]:
    # Preserve the original warm-up request, but do not share its session
    # between concurrent workers.
    warmup = make_session(MAGENTA_BASE_URL + "/")
    try:
        try:
            warmup.get(MAGENTA_BASE_URL, timeout=(10, 20))
        except requests.RequestException as exc:
            LOG.warning("Magenta warm-up failed (continuing): %s", exc)
    finally:
        warmup.close()
    utc_today = datetime.now(UTC).date()
    with ThreadPoolExecutor(max_workers=min(DAY_WORKERS, days)) as pool:
        daily_channels = list(pool.map(
            lambda offset: _fetch_magenta_day(offset, utc_today),
            range(days),
        ))
    channels_by_id: dict[str, dict] = {}
    for raw_channels in daily_channels:
        for channel in raw_channels:
            if (
                not isinstance(channel, dict)
                or channel.get("type") != "channel"
                or not channel.get("guid")
            ):
                continue

            guid = str(channel["guid"]).strip()
            if not guid:
                continue
            name = channel.get("title") or channel.get("callSign") or guid
            logos = channel.get("logos") or {}
            logo = logos.get("square") or logos.get("wide") or ""

            if guid not in channels_by_id:
                channels_by_id[guid] = {
                    "id": guid,
                    "name": name,
                    "logo": logo,
                    "items": {},
                }
            target = channels_by_id[guid]
            if not target["name"]:
                target["name"] = name
            if not target["logo"]:
                target["logo"] = logo
            for program in channel.get("items") or []:
                if not isinstance(program, dict):
                    continue
                start_time = program.get("startTime")
                end_time = program.get("endTime")
                title = program.get("title")
                program_id = (
                    program.get("programGuid")
                    or program.get("guid")
                    or f"{start_time}|{end_time}|{title}"
                )
                target["items"][str(program_id)] = {
                    "title": title,
                    "startTime": start_time,
                    "endTime": end_time,
                    "description": program.get("description"),
                    "genres": program.get("genres"),
                }
    result = []
    for channel in channels_by_id.values():
        channel["items"] = sorted(
            channel["items"].values(),
            key=lambda item: item.get("startTime") or "",
        )
        result.append(channel)

    result.sort(key=lambda channel: channel.get("name") or "")
    return result

def add_digea_channel(root: ET.Element, channel: dict, xml_id: str) -> None:
    node = ET.SubElement(root, "channel", {"id": xml_id})
    ET.SubElement(node, "display-name", {"lang": "el"}).text = channel.get("name", xml_id)
    logo = channel.get("img")
    if logo:
        ET.SubElement(node, "icon", {"src": urljoin(BASE_URL + "/", logo)})

def add_magenta_channel(root: ET.Element, channel: dict, xml_id: str) -> None:
    node = ET.SubElement(root, "channel", {"id": xml_id})
    ET.SubElement(node, "display-name", {"lang": "el"}).text = channel.get("name") or channel["id"]
    if channel.get("logo"):
        ET.SubElement(node, "icon", {"src": channel["logo"]})

def add_digea_programme(root: ET.Element, event: dict, xml_id: str) -> None:
    node = ET.SubElement(root, "programme", {
        "channel": xml_id,
        "start": xmltv_time(event["actual_time"]),
        "stop": xmltv_time(event["end_time"]),
    })
    ET.SubElement(node, "title", {"lang": "el"}).text = event.get("title", "")
    if event.get("long_synopsis"):
        ET.SubElement(node, "desc", {"lang": "el"}).text = event["long_synopsis"]
    if event.get("event_id"):
        ET.SubElement(node, "episode-num", {"system": "onscreen"}).text = str(event["event_id"])
    parental = event.get("parental_gre")
    if parental not in (None, "", "0", 0):
        rating = ET.SubElement(node, "rating", {"system": "DIGEA"})
        ET.SubElement(rating, "value").text = str(parental)

def add_magenta_programme(root: ET.Element, program: dict, xml_id: str) -> None:
    start_dt = datetime.fromisoformat(str(program["startTime"]).replace("Z", "+00:00"))
    stop_dt = datetime.fromisoformat(str(program["endTime"]).replace("Z", "+00:00"))
    if start_dt.tzinfo is None or stop_dt.tzinfo is None:
        raise ValueError("Magenta timestamp has no timezone offset; refusing to guess")
    if stop_dt <= start_dt:
        raise ValueError("programme stop must be after start")
    node = ET.SubElement(root, "programme", {
        "channel": xml_id,
        "start": xmltv_time(start_dt),
        "stop": xmltv_time(stop_dt),
    })
    ET.SubElement(node, "title", {"lang": "el"}).text = program.get("title") or "No title"
    if program.get("description"):
        ET.SubElement(node, "desc", {"lang": "el"}).text = program["description"]
    genres = program.get("genres") or []
    if isinstance(genres, str):
        genres = [genres]
    if isinstance(genres, list):
        for genre in dict.fromkeys(g for g in genres if g):
            ET.SubElement(node, "category", {"lang": "el"}).text = str(genre)

def build_xml(
    source: str,
    digea: tuple[list[dict], list[dict]] | None,
    magenta: list[dict] | None,
) -> tuple[ET.ElementTree, dict]:
    root = ET.Element("tv", {
        "generator-info-name": "DIGEA + MagentaTV + Cyta XMLTV Generator",
        "generator-info-url": "https://github.com/",
        "generattor-info-time": datetime.now(ZoneInfo("Europe/Athens")).strftime("%d/%m/%Y %H:%M:%S"),
    })
    channel_ids: set[str] = set()
    channel_count = programme_count = skipped = 0
    digea_map: dict[str, str] = {}

    if source in ("digea", "all") and digea is not None:
        channels, events = digea
        digea_map = build_channel_id_map(channels)
        for channel in channels:
            xml_id = digea_map[str(channel["id"])]
            if xml_id in channel_ids:
                raise ValueError(f"Duplicate DIGEA XML channel ID: {xml_id}")
            channel_ids.add(xml_id)
            add_digea_channel(root, channel, xml_id)
            channel_count += 1
        valid = set(digea_map)
        for event in events:
            source_id = str(event.get("channel_id"))
            if (
                source_id not in valid
                or not event.get("actual_time")
                or not event.get("end_time")
            ):
                skipped += 1
                continue
            add_digea_programme(root, event, digea_map[source_id])
            programme_count += 1
    if source in ("magenta", "all") and magenta is not None:
        magenta_name_counts: dict[str, int] = defaultdict(int)

        for channel in magenta:
            source_id = str(channel.get("id") or "").strip()
            if not source_id:
                continue

            display_name = str(channel.get("name") or source_id).strip()
            base_name = channel_name_to_latin(display_name)
            magenta_name_counts[base_name] += 1
            if magenta_name_counts[base_name] == 1:
                xml_id = base_name + ".magenta"
            else:
                safe_source_id = re.sub(
                    r"[^A-Za-z0-9._-]+", ".", source_id
                ).strip(".")
                xml_id = f"{base_name}_{safe_source_id}.magenta"
            if xml_id in channel_ids:
                raise ValueError(f"Duplicate MagentaTV XML channel ID: {xml_id}")
            channel_ids.add(xml_id)
            add_magenta_channel(root, channel, xml_id)
            channel_count += 1
            for program in channel.get("items") or []:
                if not program.get("startTime") or not program.get("endTime"):
                    skipped += 1
                    continue
                try:
                    add_magenta_programme(root, program, xml_id)
                    programme_count += 1
                except (ValueError, TypeError, KeyError) as exc:
                    LOG.warning(
                        "Skipping invalid Magenta programme (%s): %s",
                        source_id, exc,
                    )
                    skipped += 1
    # One final chronological sort for XMLTV programmes.
    channel_nodes = [node for node in root if node.tag == "channel"]
    programme_nodes = [node for node in root if node.tag == "programme"]
    programme_nodes.sort(
        key=lambda node: (
            node.attrib.get("start", ""),
            node.attrib.get("channel", ""),
        )
    )
    root[:] = channel_nodes + programme_nodes
    ids = [node.attrib["id"] for node in channel_nodes]
    if len(ids) != len(set(ids)):
        raise AssertionError("Duplicate XMLTV channel IDs detected")

    known_ids = set(ids)
    dangling = [
        node.attrib.get("channel")
        for node in programme_nodes
        if node.attrib.get("channel") not in known_ids
    ]
    if dangling:
        raise AssertionError(
            f"Programmes reference missing channels: {dangling[:5]}"
        )
    return ET.ElementTree(root), {
        "channels": channel_count,
        "programmes": programme_count,
        "skipped": skipped,
        "channel_ids": ids,
        "digea_id_map": digea_map,
    }

def write_channel_ids(ids: list[str]) -> None:
    """Write one XMLTV channel ID per line beside this Python script."""
    output = Path(__file__).resolve().parent / "channel_ids.txt"
    with output.open("w", encoding="utf-8", newline="\n") as handle:
        for channel_id in ids:
            handle.write(f"{channel_id}\n")
    LOG.info("Channel IDs saved: %s", output)

def write_xml_atomic(tree: ET.ElementTree, output: str) -> None:
    path = Path(output).expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=path.name + ".", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "wb") as handle:
            tree.write(handle, encoding="utf-8", xml_declaration=True)
            handle.flush()
            os.fsync(handle.fileno())
        ET.parse(temp_name)
        os.replace(temp_name, path)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise



# --- Cyta provider implementation (integrated from the supplied Cyta script) ---
import argparse
import json
import os
import re
import unicodedata
import sys
import time
import urllib.parse
import urllib.request
import urllib.error
import xml.etree.ElementTree as ET
from datetime import datetime, date, time as dtime, timedelta, timezone
from zoneinfo import ZoneInfo

cyta_base = "https://epg.cyta.com.cy/api/mediacatalog"
cyta_tz = ZoneInfo("Europe/Athens")
cyta_language = "1"
cyta_default_channel_chunk = 20


def cyta_request_json(endpoint, params, timeout=30):
    url = f"{cyta_base}/{endpoint}?{urllib.parse.urlencode(params, doseq=True)}"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "el-GR,el;q=0.9,en-US;q=0.8,en;q=0.7",
        "Referer": "https://epg.cyta.com.cy/tv-guide/el",
    }
    # Προαιρετικά: ο χρήστης μπορεί να ορίσει δικό του cookie στο περιβάλλον,
    # χωρίς να αποθηκεύεται μέσα στο script.
    cookie = os.environ.get("CYTA_COOKIE")
    if cookie:
        headers["Cookie"] = cookie
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
            charset = response.headers.get_content_charset() or "utf-8"
            return json.loads(raw.decode(charset))
    except urllib.error.HTTPError as exc:
        detail = exc.read(500).decode("utf-8", "replace")
        raise RuntimeError(f"Η Cyta επέστρεψε HTTP {exc.code} για {endpoint}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Αδυναμία σύνδεσης με τη Cyta ({endpoint}): {exc.reason}") from exc
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Η απάντηση του endpoint {endpoint} δεν είναι έγκυρο JSON.") from exc


def cyta_unwrap_list(data, preferred_keys=()):
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in preferred_keys:
            value = data.get(key)
            if isinstance(value, list):
                return value
        for value in data.values():
            if isinstance(value, list) and (not value or isinstance(value[0], dict)):
                return value
    raise ValueError("Μη αναμενόμενη μορφή JSON από το API της Cyta.")


def cyta_walk_dicts(obj):
    if isinstance(obj, dict):
        yield obj
        for value in obj.values():
            yield from cyta_walk_dicts(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from cyta_walk_dicts(value)


def cyta_first_value(d, keys):
    for key in keys:
        value = d.get(key)
        if value is not None and value != "":
            return value
    return None


def cyta_build_category_map(categories_json):
    result = {}
    for d in cyta_walk_dicts(categories_json or []):
        cid = cyta_first_value(d, ("id", "ID", "categoryId", "categoryID", "code"))
        name = cyta_first_value(d, ("name", "title", "categoryName", "description"))
        if cid is not None and name:
            result[str(cid)] = str(name)
    return result


def cyta_build_channel_map(channels_json, category_map):
    result = {}
    for d in cyta_walk_dicts(channels_json or []):
        cid = cyta_first_value(d, ("channelId", "channelID", "id"))
        name = cyta_first_value(d, ("name", "channelName", "title", "displayName"))
        if cid is None or not name:
            continue
        number = cyta_first_value(d, ("number", "channelNumber", "lcn", "position"))
        raw_cats = cyta_first_value(d, ("categories", "categoryIds", "subjectIds", "categoryId", "category"))
        category_names = []
        if isinstance(raw_cats, list):
            for item in raw_cats:
                if isinstance(item, dict):
                    cat_id = cyta_first_value(item, ("id", "ID", "categoryId", "code"))
                    cat_name = cyta_first_value(item, ("name", "title", "categoryName"))
                    label = cat_name or (category_map.get(str(cat_id)) if cat_id is not None else None)
                    if label:
                        category_names.append(str(label))
                else:
                    category_names.append(category_map.get(str(item), str(item)))
        elif raw_cats is not None:
            category_names.append(category_map.get(str(raw_cats), str(raw_cats)))
        result[str(cid)] = {
            "name": str(name),
            "number": str(number) if number is not None else None,
            "categories": list(dict.fromkeys(category_names)),
        }
    return result



def cyta_channel_slug(name, fallback_id):
    """Μετατρέπει το όνομα καναλιού σε λατινικό, ασφαλές XMLTV ID."""
    greek = {
        "α": "a", "β": "v", "γ": "g", "δ": "d", "ε": "e",
        "ζ": "z", "η": "i", "θ": "th", "ι": "i", "κ": "k",
        "λ": "l", "μ": "m", "ν": "n", "ξ": "x", "ο": "o",
        "π": "p", "ρ": "r", "σ": "s", "ς": "s", "τ": "t",
        "υ": "y", "φ": "f", "χ": "ch", "ψ": "ps", "ω": "o",
    }
    normalized = unicodedata.normalize("NFKD", str(name).strip().lower())
    normalized = "".join(ch for ch in normalized if not unicodedata.combining(ch))
    transliterated = "".join(greek.get(ch, ch) for ch in normalized)
    slug = re.sub(r"[^a-z0-9]+", "-", transliterated).strip("-")
    return (slug or f"channel-{fallback_id}") + ".cyta"


def cyta_xmltv_time(milliseconds):
    dt = datetime.fromtimestamp(int(milliseconds) / 1000, tz=cyta_tz)
    return dt.strftime("%Y%m%d%H%M%S %z")


def cyta_add_text(parent, tag, value):
    child = ET.SubElement(parent, tag)
    child.text = str(value)
    return child


def cyta_fetch_all(days, language, chunk_size):
    print("Λήψη λίστας καναλιών...")
    channels_raw = cyta_request_json("fetchChannels", {"language": language})
    channels = cyta_unwrap_list(channels_raw, ("channels", "channelList", "data"))
    if not channels:
        raise RuntimeError("Η Cyta δεν επέστρεψε κανάλια.")

    print("Λήψη κατηγοριών...")
    categories_raw = cyta_request_json("fetchChannelCategories", {"language": language})
    categories = cyta_unwrap_list(categories_raw, ("categories", "channelCategories", "data"))

    channel_ids = []
    for item in channels:
        if isinstance(item, dict):
            cid = cyta_first_value(item, ("id", "channelId", "channelID"))
            if cid is not None:
                channel_ids.append(str(cid))
    channel_ids = list(dict.fromkeys(channel_ids))
    if not channel_ids:
        raise RuntimeError("Δεν βρέθηκαν channel IDs στη λίστα καναλιών.")

    merged = {}
    today = datetime.now(cyta_tz).date()
    print(f"Λήψη προγράμματος για {len(channel_ids)} κανάλια, {days} ημέρες...")
    for day_offset in range(days):
        local_day = today + timedelta(days=day_offset)
        start_local = datetime.combine(local_day, dtime.min, tzinfo=cyta_tz)
        end_local = datetime.combine(local_day + timedelta(days=1), dtime.min, tzinfo=cyta_tz) - timedelta(milliseconds=1)
        start_ms = int(start_local.astimezone(timezone.utc).timestamp() * 1000)
        end_ms = int(end_local.astimezone(timezone.utc).timestamp() * 1000)

        for pos in range(0, len(channel_ids), chunk_size):
            batch = channel_ids[pos:pos + chunk_size]
            epg_raw = cyta_request_json("fetchEpg", {
                "startTimeEpoch": start_ms,
                "endTimeEpoch": end_ms,
                "language": language,
                "channelIds": ",".join(batch),
            })
            if not isinstance(epg_raw, dict) or not isinstance(epg_raw.get("channelEpgs"), list):
                raise RuntimeError("Το fetchEpg επέστρεψε μη αναμενόμενη δομή JSON.")
            for block in epg_raw["channelEpgs"]:
                cid = str(block.get("channelId", ""))
                if not cid:
                    continue
                target = merged.setdefault(cid, {"channelId": cid, "epgPlayables": []})
                target["epgPlayables"].extend(block.get("epgPlayables", []))
            time.sleep(0.15)

    # Αφαίρεση διπλότυπων εκπομπών (αν υπάρχουν επικαλύψεις στα ημερήσια αιτήματα).
    for block in merged.values():
        unique = {}
        for item in block["epgPlayables"]:
            key = (str(item.get("id", "")), str(item.get("startTime", "")), str(item.get("endTime", "")))
            unique[key] = item
        block["epgPlayables"] = list(unique.values())

    return {"channelEpgs": list(merged.values())}, channels, categories


def cyta_convert(epg, channels, categories, output):
    cat_map = cyta_build_category_map(categories)
    # Τα ονόματα όλων των καναλιών προέρχονται από την αρχική γλώσσα
    # που έχει οριστεί στο --language (προεπιλογή: 1).
    channel_map = cyta_build_channel_map(channels, cat_map)
    root = ET.Element("tv", {
        "generator-info-name": "cyta_epg.py",
        "generator-info-url": "https://www.cyta.com.cy/",
    })

    # Αντιστοίχιση του αρχικού API channel ID σε ID από το όνομα του καναλιού.
    # Αν δύο ονόματα παράγουν ίδιο slug, προστίθεται το αρχικό ID για μοναδικότητα.
    xml_ids = {}
    used_xml_ids = set()
    for block in epg["channelEpgs"]:
        original_id = str(block.get("channelId", "")).strip()
        if not original_id or original_id in xml_ids:
            continue
        channel_name = channel_map.get(original_id, {}).get("name") or f"Cyta channel {original_id}"
        candidate = cyta_channel_slug(channel_name, original_id)
        if candidate in used_xml_ids:
            candidate = f"{candidate[:-5]}-{original_id}.cyta"
        xml_ids[original_id] = candidate
        used_xml_ids.add(candidate)

    seen_ids = set()
    for block in epg["channelEpgs"]:
        cid = str(block.get("channelId", "")).strip()
        if not cid or cid in seen_ids:
            continue
        seen_ids.add(cid)
        info = channel_map.get(cid, {})
        xml_channel_id = xml_ids[cid]
        ch = ET.SubElement(root, "channel", {"id": xml_channel_id})
        # Keep only the channel name as display-name; omit the LCN/number.
        cyta_add_text(ch, "display-name", info.get("name") or f"Cyta channel {cid}")
        # XMLTV does not allow <category> inside <channel>; omit Cyta
        # channel categories to keep the generated document schema-compatible.

    count = 0
    for block in epg["channelEpgs"]:
        cid = str(block.get("channelId", "")).strip()
        if not cid:
            continue
        for item in block.get("epgPlayables", []):
            title = item.get("name")
            start, stop = item.get("startTime"), item.get("endTime")
            if not title or start is None or stop is None:
                continue
            programme = ET.SubElement(root, "programme", {
                "start": cyta_xmltv_time(start),
                "stop": cyta_xmltv_time(stop),
                "channel": xml_ids[cid],
            })
            cyta_add_text(programme, "title", title)
            rating = item.get("rating")
            if rating:
                rating_el = ET.SubElement(programme, "rating", {"system": "Cyta"})
                cyta_add_text(rating_el, "value", rating)
            count += 1

    ET.indent(root, space="  ")
    ET.ElementTree(root).write(output, encoding="utf-8", xml_declaration=True)
    return len(seen_ids), count


def main():
    parser = argparse.ArgumentParser(description="Αυτόματο Cyta EPG -> XMLTV (Europe/Athens)")
    parser.add_argument("--days", type=int, default=7, help="Πόσες ημέρες προγράμματος (προεπιλογή: 7)")
    parser.add_argument("--language", default=cyta_language, help="Κωδικός γλώσσας API για το EPG (προεπιλογή: 1)")
    parser.add_argument("--chunk-size", type=int, default=cyta_default_channel_chunk, help="Κανάλια ανά αίτημα EPG")
    parser.add_argument("-o", "--output", default="epg.xml", help="Αρχείο XMLTV εξόδου")
    args = parser.parse_args()
    if args.days < 1 or args.days > 14:
        parser.error("--days πρέπει να είναι από 1 έως 14.")
    if args.chunk_size < 1 or args.chunk_size > 100:
        parser.error("--chunk-size πρέπει να είναι από 1 έως 100.")

    epg, channels, categories = cyta_fetch_all(args.days, args.language, args.chunk_size)
    channel_count, programme_count = cyta_convert(epg, channels, categories, args.output)
    print(f"Ολοκληρώθηκε: {programme_count} εκπομπές σε {channel_count} κανάλια -> {args.output}")



def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate a combined DIGEA + MagentaTV + Cyta XMLTV EPG"
    )
    parser.add_argument(
        "--source", choices=("digea", "magenta", "cyta", "all"), default="all"
    )
    parser.add_argument(
        "--days", type=int, default=7,
        help="Number of days (1-14; default: 7)",
    )
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    parser.add_argument("--cyta-language", default="1", help="Cyta API language code")
    parser.add_argument("--cyta-chunk-size", type=int, default=20, help="Cyta channels per EPG request")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    if not 1 <= args.days <= 14:
        parser.error("--days must be between 1 and 14")
    if not 1 <= args.cyta_chunk_size <= 100:
        parser.error("--cyta-chunk-size must be between 1 and 100")
    return args

def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        # Fetch all selected providers concurrently.
        with ThreadPoolExecutor(max_workers=3) as pool:
            digea_future = (
                pool.submit(fetch_digea, args.days)
                if args.source in ("digea", "all") else None
            )
            magenta_future = (
                pool.submit(fetch_magenta, args.days)
                if args.source in ("magenta", "all") else None
            )
            cyta_future = (
                pool.submit(
                    cyta_fetch_all, args.days, args.cyta_language,
                    args.cyta_chunk_size
                ) if args.source in ("cyta", "all") else None
            )
            digea_data = digea_future.result() if digea_future else None
            magenta_data = magenta_future.result() if magenta_future else None
            cyta_data = cyta_future.result() if cyta_future else None

        # Build the DIGEA/MagentaTV part using the original implementation.
        base_source = args.source if args.source in ("digea", "magenta", "all") else "digea"
        tree, stats = build_xml(base_source, digea_data, magenta_data)

        # Convert Cyta through its original XMLTV converter, then merge its nodes.
        if cyta_data is not None:
            cyta_epg, cyta_channels, cyta_categories = cyta_data
            with tempfile.TemporaryDirectory() as temp_dir:
                cyta_path = Path(temp_dir) / "cyta.xml"
                cyta_channel_count, cyta_programme_count = cyta_convert(
                    cyta_epg, cyta_channels, cyta_categories, str(cyta_path)
                )
                cyta_root = ET.parse(cyta_path).getroot()
                root = tree.getroot()
                current_ids = {
                    node.attrib["id"] for node in root.findall("channel")
                    if "id" in node.attrib
                }
                incoming_ids = {
                    node.attrib["id"] for node in cyta_root.findall("channel")
                    if "id" in node.attrib
                }
                collisions = current_ids.intersection(incoming_ids)
                if collisions:
                    raise ValueError(
                        "Duplicate XMLTV channel IDs across providers: "
                        + ", ".join(sorted(collisions))
                    )
                for node in list(cyta_root):
                    if node.tag in ("channel", "programme"):
                        root.append(node)

            channels = [node for node in tree.getroot() if node.tag == "channel"]
            programmes = [node for node in tree.getroot() if node.tag == "programme"]
            programmes.sort(key=lambda node: (
                node.attrib.get("start", ""), node.attrib.get("channel", "")
            ))
            tree.getroot()[:] = channels + programmes
            stats["channels"] += cyta_channel_count
            stats["programmes"] += cyta_programme_count
            stats["channel_ids"] = [node.attrib["id"] for node in channels]

        ET.indent(tree, space="  ")
        write_xml_atomic(tree, args.output)
        write_channel_ids(stats["channel_ids"])
        LOG.info(
            "SUCCESS: source=%s days=%s channels=%s programmes=%s "
            "skipped=%s output=%s",
            args.source,
            args.days,
            stats["channels"],
            stats["programmes"],
            stats["skipped"],
            Path(args.output).resolve(),
        )
        return 0

    except Exception as exc:
        LOG.exception("EPG generation failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Combined DIGEA + MagentaTV + Cyta + Cablenet XMLTV generator.

Parallel fetching is used for daily schedules and for all selected providers.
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
from contextlib import nullcontext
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
# Four concurrent day requests per provider; all selected providers run concurrently.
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
        response = None
        try:
            response = session.request(
                method, url, params=params, data=data, timeout=(15, 45)
            )
            response.raise_for_status()
            if not response.text.strip():
                raise ValueError("Empty response")
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            status = response.status_code if response is not None else "-"
            content_type = (
                response.headers.get("Content-Type", "-")
                if response is not None else "-"
            )
            LOG.warning(
                "%s %s attempt %s/%s: HTTP=%s content-type=%s error=%s",
                method, url, attempt, retries, status, content_type, exc,
            )
            if attempt < retries:
                wait = delay * attempt
                LOG.info("Retrying %s in %ss", url, wait)
                time.sleep(wait)
    raise RuntimeError(f"Unable to retrieve JSON from {url}: {last_error}") from last_error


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
        "generator-info-name": "DIGEA + MagentaTV + Cyta + Cablenet XMLTV Generator",
        "generator-info-url": "https://github.com/",
        "source-info-name": datetime.now(ZoneInfo("Europe/Athens")).strftime("%d/%m/%Y %H:%M:%S"),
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

def write_channel_ids(ids: list[str], output: str | None = None) -> None:
    """Atomically write channel IDs, by default beside the script."""
    path = (
        Path(output).expanduser().resolve() if output is not None
        else Path(__file__).resolve().parent / "channel_ids.txt"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write("".join(f"{channel_id}\n" for channel_id in ids))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, path)
    except Exception:
        Path(temp_name).unlink(missing_ok=True)
        raise
    LOG.info("Channel IDs saved: %s", path)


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


def validate_cyta_proxy(proxy_url: str) -> str:
    """Accept an explicitly configured proxy; never log its URL or credentials."""
    try:
        parts = urllib.parse.urlsplit(proxy_url)
        valid = (
            parts.scheme.lower() in ("http", "https", "socks4", "socks4a", "socks5", "socks5h")
            and bool(parts.hostname)
            and parts.port is not None
            and 1 <= parts.port <= 65535
            and parts.path in ("", "/")
            and not parts.query
            and not parts.fragment
            and not any(ch.isspace() for ch in proxy_url)
        )
    except ValueError:
        valid = False
    if not valid:
        raise RuntimeError(
            "Invalid CYTA_PROXY: expected http(s)://HOST:PORT or "
            "socks4(a)://HOST:PORT or socks5(h)://HOST:PORT (optional URL-encoded credentials)"
        )
    return proxy_url


def cyta_proxy_request_json(endpoint, url, headers, proxy_url, timeout, retries, *, shared_session=None):
    """Use a private session for Cyta only; do not inherit global proxy settings."""
    proxy_url = validate_cyta_proxy(proxy_url)
    scheme = urllib.parse.urlsplit(proxy_url).scheme.lower()
    # The public API requires no Cyta authentication cookie. Avoid sending any
    # existing cookie through the proxy. The standard TLS checks remain enabled.
    public_headers = {key: value for key, value in headers.items()
                      if key.lower() not in ("cookie", "authorization", "proxy-authorization")}
    last_error = "no request"
    # Reuse the provider's connection pool when available. Standalone calls
    # still own/close a new private session. Never send provider cookies via
    # a proxy, even if a previous response attempted to set one.
    session_context = nullcontext(shared_session) if shared_session is not None else requests.Session()
    with session_context as session:
        session.trust_env = False
        for attempt in range(1, retries + 1):
            status, content_type = "-", "-"
            try:
                session.cookies.clear()
                # Proxy credentials are handled by requests itself. Do not
                # redirect to different hosts or weaken TLS verification.
                with session.get(
                    url,
                    headers=public_headers,
                    proxies={"https": proxy_url},
                    timeout=(timeout, timeout),
                    verify=True,
                    allow_redirects=False,
                ) as response:
                    status = response.status_code
                    content_type = response.headers.get("Content-Type", "-")
                    if 200 <= status < 300:
                        return response.json()
                    if status not in (408, 429) and not 500 <= status < 600:
                        raise RuntimeError(f"Cyta {endpoint} via proxy: HTTP {status}")
                    last_error = f"HTTP {status}"
            except (requests.RequestException, ValueError) as exc:
                # Exception text may include the URL of an authenticated proxy.
                # Log only the exception's class and suppress chained details.
                last_error = type(exc).__name__
                if isinstance(exc, requests.exceptions.InvalidSchema):
                    raise RuntimeError(
                        "Cyta proxy protocol unavailable; install requests[socks] for SOCKS"
                    ) from None

            LOG.warning(
                "Cyta %s via %s proxy attempt %s/%s: HTTP=%s content-type=%s error=%s",
                endpoint, scheme, attempt, retries, status, content_type, last_error,
            )
            if attempt < retries:
                wait = min(2 ** attempt, 16)
                LOG.info("Retrying Cyta %s via proxy in %ss", endpoint, wait)
                time.sleep(wait)
    raise RuntimeError(
        f"Cyta {endpoint} via proxy failed after {retries} attempts: {last_error}"
    ) from None


def cyta_request_json(endpoint, params, timeout=30, retries=3, *, shared_session=None):
    url = f"{cyta_base}/{endpoint}?{urllib.parse.urlencode(params, doseq=True)}"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "el-GR,el;q=0.9,en-US;q=0.8,en;q=0.7",
        "Referer": "https://epg.cyta.com.cy/tv-guide/el",
    }
    proxy_url = os.environ.get("CYTA_PROXY", "").strip()
    if proxy_url:
        return cyta_proxy_request_json(endpoint, url, headers, proxy_url, timeout, retries, shared_session=shared_session)

    # Προαιρετικά: cookie μόνο κατά την απευθείας σύνδεση.
    cookie = os.environ.get("CYTA_COOKIE")
    if cookie:
        headers["Cookie"] = cookie
    req = urllib.request.Request(url, headers=headers)
    last_error = None
    for attempt in range(1, retries + 1):
        status, content_type = "-", "-"
        try:
            with urllib.request.urlopen(req, timeout=timeout) as response:
                status = response.status
                content_type = response.headers.get("Content-Type", "-")
                charset = response.headers.get_content_charset() or "utf-8"
                return json.loads(response.read().decode(charset))
        except urllib.error.HTTPError as exc:
            last_error = exc
            status = exc.code
            content_type = exc.headers.get("Content-Type", "-") if exc.headers else "-"
            exc.close()
            # A permanent client error should not be retried.
            if status not in (408, 429) and not 500 <= status < 600:
                raise RuntimeError(f"Cyta {endpoint}: HTTP {status}") from exc
        except (urllib.error.URLError, OSError, ValueError, UnicodeError) as exc:
            last_error = exc
        LOG.warning(
            "Cyta %s attempt %s/%s: HTTP=%s content-type=%s error=%s",
            endpoint, attempt, retries, status, content_type, last_error,
        )
        if attempt < retries:
            wait = min(2 ** attempt, 16)
            LOG.info("Retrying Cyta %s in %ss", endpoint, wait)
            time.sleep(wait)
    raise RuntimeError(f"Cyta {endpoint} failed after {retries} attempts: {last_error}") from last_error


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
    slug = re.sub(r"[^a-z0-9]+", ".", transliterated).strip("-")
    return (slug or f"channel-{fallback_id}") + ".cyta"


def cyta_xmltv_time(milliseconds):
    dt = datetime.fromtimestamp(int(milliseconds) / 1000, tz=cyta_tz)
    return dt.strftime("%Y%m%d%H%M%S %z")


def cyta_add_text(parent, tag, value):
    child = ET.SubElement(parent, tag)
    child.text = str(value)
    return child


def cyta_fetch_all(days, language, chunk_size, *, retries=3, channel_limit=None):
    proxy_url = os.environ.get("CYTA_PROXY", "").strip()
    if proxy_url:
        validate_cyta_proxy(proxy_url)
        with requests.Session() as session:
            session.trust_env = False
            return _cyta_fetch_all(days, language, chunk_size, retries=retries,
                                   channel_limit=channel_limit, shared_session=session)
    return _cyta_fetch_all(days, language, chunk_size, retries=retries,
                           channel_limit=channel_limit)


def _cyta_fetch_all(days, language, chunk_size, *, retries, channel_limit, shared_session=None):
    def fetch(endpoint, params):
        return cyta_request_json(endpoint, params, retries=retries,
                                 shared_session=shared_session)

    print("Λήψη λίστας καναλιών...")
    channels_raw = fetch("fetchChannels", {"language": language})
    channels = cyta_unwrap_list(channels_raw, ("channels", "channelList", "data"))
    if not channels:
        raise RuntimeError("Η Cyta δεν επέστρεψε κανάλια.")

    print("Λήψη κατηγοριών...")
    categories_raw = fetch("fetchChannelCategories", {"language": language})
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

    if channel_limit is not None:
        channel_ids = channel_ids[:channel_limit]
        selected = set(channel_ids)
        channels = [item for item in channels if isinstance(item, dict)
                    and str(cyta_first_value(item, ("id", "channelId", "channelID"))) in selected]
        LOG.info("Cyta diagnostic: limited to %d channels", len(channel_ids))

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
            LOG.info("Cyta %s: batch %d/%d (%d channels)", local_day,
                     pos // chunk_size + 1, (len(channel_ids) + chunk_size - 1) // chunk_size,
                     len(batch))
            epg_raw = fetch("fetchEpg", {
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


# --- Cablenet: the public TV guide publishes one JSON file per UTC date. ---
CABLENET_GUIDE = "https://cablenet.com.cy/tv/tv-guide/"
CABLENET_PLUGIN = "https://cablenet.com.cy/wp-content/plugins/tv-guide-plugin/"
CABLENET_DATA = CABLENET_PLUGIN + "data/"
CABLENET_LOGOS = CABLENET_PLUGIN + "assets/logos/"


def cablenet_text(value: Any) -> str:
    """Remove only characters that XML 1.0 cannot represent."""
    if not isinstance(value, str):
        return ""
    return re.sub(
        r"[^\x09\x0A\x0D\x20-\uD7FF\uE000-\uFFFD\U00010000-\U0010FFFF]", "", value
    ).strip()


def parse_cablenet_day(payload: Any) -> tuple[dict[str, str], list[tuple], int]:
    """Normalize the observed public guide structure; timestamps must carry offsets."""
    if isinstance(payload, dict):
        rows = payload.values()
    elif isinstance(payload, list):
        rows = payload
    else:
        raise ValueError("Cablenet: unexpected JSON structure")

    channels: dict[str, str] = {}
    programmes: list[tuple] = []
    skipped = 0
    for channel in rows:
        if not isinstance(channel, dict):
            skipped += 1
            continue
        cid = str(channel.get("id") or "").strip()
        name = cablenet_text(channel.get("ch"))
        if not cid or not name or not re.fullmatch(r"[A-Za-z0-9_-]+", cid):
            skipped += 1
            continue
        channels[cid] = name
        entries = channel.get("pr") or []
        if not isinstance(entries, list):
            skipped += 1
            continue
        for item in entries:
            if not isinstance(item, dict):
                skipped += 1
                continue
            try:
                title = cablenet_text(item.get("ti"))
                start = datetime.fromisoformat(str(item["df"]).replace("Z", "+00:00"))
                stop = datetime.fromisoformat(str(item["dt"]).replace("Z", "+00:00"))
                if not title or start.tzinfo is None or stop.tzinfo is None or stop <= start:
                    raise ValueError("Invalid title or interval")
            except (KeyError, ValueError, TypeError):
                skipped += 1
                continue
            description = cablenet_text(item.get("ld")) or cablenet_text(item.get("sd"))
            programmes.append((cid, start.astimezone(UTC), stop.astimezone(UTC), title, description))
    if not channels or not programmes:
        raise ValueError("Cablenet: no usable channels/programmes in JSON")
    return channels, programmes, skipped


def fetch_cablenet_day(day: date) -> tuple[dict[str, str], list[tuple], int] | None:
    url = CABLENET_DATA + f"epg{day.isoformat()}.json"
    with make_session(CABLENET_GUIDE) as session:
        last_error = None
        for attempt in range(1, 4):
            response = None
            try:
                response = session.get(url, timeout=(15, 45))
                # The last requested date may not have been published yet.
                if response.status_code == 404:
                    LOG.warning("Cablenet %s: daily JSON not available (HTTP 404)", day)
                    return None
                if 400 <= response.status_code < 500 and response.status_code not in (408, 429):
                    raise RuntimeError(f"Cablenet {day}: HTTP {response.status_code}")
                response.raise_for_status()
                result = parse_cablenet_day(response.json())
                LOG.info(
                    "Cablenet %s UTC: %s channels, %s programmes, %s skipped",
                    day, len(result[0]), len(result[1]), result[2],
                )
                return result
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                LOG.warning(
                    "Cablenet %s attempt %s/3: HTTP=%s content-type=%s error=%s",
                    day, attempt,
                    response.status_code if response is not None else "-",
                    response.headers.get("Content-Type", "-") if response is not None else "-",
                    exc,
                )
                if attempt < 3:
                    time.sleep(2 ** attempt)
        raise RuntimeError(f"Cablenet {day}: exhausted retries: {last_error}") from last_error


def build_cablenet_xml(
    days: int, *, today: date | None = None
) -> tuple[ET.Element, int, tuple[str, ...]]:
    # Align to Athens calendar dates, just like DIGEA. The UTC date preceding
    # today is required for midnight/early-morning listings in Cyprus/Greece.
    today = today or datetime.now(ATHENS).date()
    window_start = datetime.combine(today, dt_time.min, tzinfo=ATHENS).astimezone(UTC)
    window_end = datetime.combine(today + timedelta(days=days), dt_time.min, tzinfo=ATHENS).astimezone(UTC)
    first_day = window_start.date()
    last_day = (window_end - timedelta(microseconds=1)).date()
    utc_days = [
        first_day + timedelta(days=offset)
        for offset in range((last_day - first_day).days + 1)
    ]
    channel_names: dict[str, str] = {}
    programmes: dict[tuple, tuple] = {}
    missing: list[str] = []
    skipped = 0

    with ThreadPoolExecutor(max_workers=min(DAY_WORKERS, len(utc_days))) as pool:
        futures = {day: pool.submit(fetch_cablenet_day, day) for day in utc_days}
        for day, future in futures.items():
            try:
                result = future.result()
                if result is None:
                    missing.append(day.isoformat())
                    continue
                names, entries, invalid = result
            except Exception as exc:
                missing.append(day.isoformat())
                LOG.warning("Cablenet %s: daily download failed: %s", day, exc)
                continue
            skipped += invalid
            channel_names.update(names)
            for entry in entries:
                cid, start, stop, title, description = entry
                if stop <= window_start or start >= window_end:
                    continue
                key = (cid, start, stop)
                previous = programmes.get(key)
                if previous is None or (not previous[4] and description):
                    programmes[key] = entry

    if not programmes:
        raise RuntimeError("Cablenet: no fresh programmes within the requested date range")

    root = ET.Element("tv")
    # Keep names consistent with the existing EPG, and add a provider suffix.
    # A source ID suffix disambiguates any repeated normalized names.
    bases = {cid: channel_name_to_latin(name) for cid, name in channel_names.items()}
    base_counts: dict[str, int] = defaultdict(int)
    for base in bases.values():
        base_counts[base] += 1
    xml_ids: dict[str, str] = {}
    for cid in sorted(channel_names, key=lambda x: (channel_names[x].casefold(), x)):
        base = bases[cid]
        xml_id = f"{base}_{cid}.cablenet" if base_counts[base] > 1 else f"{base}.cablenet"
        xml_ids[cid] = xml_id
        node = ET.SubElement(root, "channel", {"id": xml_id})
        ET.SubElement(node, "display-name").text = channel_names[cid]
        ET.SubElement(node, "icon", {"src": CABLENET_LOGOS + cid + ".png"})

    for cid, start, stop, title, description in sorted(
        programmes.values(), key=lambda entry: (entry[1], entry[0], entry[2])
    ):
        node = ET.SubElement(root, "programme", {
            "channel": xml_ids[cid],
            "start": xmltv_time(start),
            "stop": xmltv_time(stop),
        })
        ET.SubElement(node, "title").text = title
        if description:
            ET.SubElement(node, "desc").text = description

    LOG.info(
        "Cablenet coverage: %s/%s UTC files; unavailable=%s",
        len(utc_days) - len(missing), len(utc_days), ",".join(missing) or "-",
    )
    return root, skipped, tuple(missing)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate a combined DIGEA + MagentaTV + Cyta + Cablenet XMLTV EPG"
    )
    parser.add_argument(
        "--source", choices=("digea", "magenta", "cyta", "cablenet", "all"), default="all"
    )
    parser.add_argument(
        "--days", type=int, default=7,
        help="Number of days (1-14; default: 7)",
    )
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    parser.add_argument("--cyta-language", default="1", help="Cyta API language code")
    parser.add_argument("--cyta-chunk-size", type=int, default=20, help="Cyta channels per EPG request")
    parser.add_argument("--cyta-retries", type=int, default=3, help="Cyta attempts per request (1-6)")
    parser.add_argument("--cyta-channel-limit", type=int, help="Cyta-only diagnostic: fetch just the first N channels")
    parser.add_argument(
        "--fallback", metavar="XML",
        help="Previous combined XMLTV, reused only for failed providers in --source all",
    )
    parser.add_argument(
        "--channel-ids-output", metavar="FILE",
        help="Optional path for the generated channel ID list",
    )
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    if not 1 <= args.days <= 14:
        parser.error("--days must be between 1 and 14")
    if not 1 <= args.cyta_chunk_size <= 100:
        parser.error("--cyta-chunk-size must be between 1 and 100")
    if not 1 <= args.cyta_retries <= 6:
        parser.error("--cyta-retries must be between 1 and 6")
    if args.cyta_channel_limit is not None:
        if not 1 <= args.cyta_channel_limit <= 100:
            parser.error("--cyta-channel-limit must be between 1 and 100")
        if args.source != "cyta":
            parser.error("--cyta-channel-limit requires --source cyta")
        if (Path(args.output).resolve() == Path(DEFAULT_OUTPUT).resolve()
                or args.channel_ids_output is None
                or Path(args.channel_ids_output).resolve() == Path(__file__).resolve().with_name("channel_ids.txt")):
            parser.error("Diagnostic requires separate --output and --channel-ids-output paths")
    return args

PROVIDERS = ("digea", "magenta", "cyta", "cablenet")


def provider_for_channel(channel_id: str) -> str:
    """Use the existing XMLTV ID naming conventions without renaming channels."""
    if channel_id.endswith(".magenta"):
        return "magenta"
    if channel_id.endswith(".cyta"):
        return "cyta"
    if channel_id.endswith(".cablenet"):
        return "cablenet"
    return "digea"


def validate_provider(root: ET.Element, provider: str) -> None:
    if root.tag != "tv":
        raise ValueError(f"{provider}: invalid XMLTV root")
    ids = [node.attrib["id"] for node in root.findall("channel")]
    programmes = root.findall("programme")
    if not ids or not programmes:
        raise ValueError(f"{provider}: no channels or programmes")
    known_ids = set(ids)
    if len(known_ids) != len(ids):
        raise ValueError(f"{provider}: duplicate channel IDs")
    if any(provider_for_channel(cid) != provider for cid in ids):
        raise ValueError(f"{provider}: unexpected channel ID suffix")
    if any(node.get("channel") not in known_ids for node in programmes):
        raise ValueError(f"{provider}: programmes reference unknown channels")


def fetch_provider_xml(
    provider: str, args: argparse.Namespace
) -> tuple[ET.Element, int, tuple[str, ...]]:
    """Fetch and convert a provider independently; never merge a failed conversion."""
    missing_dates: tuple[str, ...] = ()
    if provider == "digea":
        tree, stats = build_xml("digea", fetch_digea(args.days), None)
        root, skipped = tree.getroot(), stats["skipped"]
    elif provider == "magenta":
        tree, stats = build_xml("magenta", None, fetch_magenta(args.days))
        root, skipped = tree.getroot(), stats["skipped"]
    elif provider == "cablenet":
        root, skipped, missing_dates = build_cablenet_xml(args.days)
    elif provider == "cyta":
        data = cyta_fetch_all(args.days, args.cyta_language, args.cyta_chunk_size,
                              retries=args.cyta_retries, channel_limit=args.cyta_channel_limit)
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "cyta.xml"
            cyta_convert(*data, str(path))
            root = ET.parse(path).getroot()
        skipped = 0
    else:
        raise ValueError(f"Unknown provider: {provider}")

    validate_provider(root, provider)
    LOG.info(
        "%s: fresh XMLTV: %s channels, %s programmes",
        provider, len(root.findall("channel")), len(root.findall("programme")),
    )
    return root, skipped, missing_dates


def read_fallback(path: str | None) -> ET.Element | None:
    if not path:
        return None
    try:
        root = ET.parse(path).getroot()
        if root.tag != "tv":
            raise ValueError("Not an XMLTV document")
        return root
    except (OSError, ET.ParseError, ValueError) as exc:
        LOG.warning("No usable fallback XML (%s): %s", path, exc)
        return None


def fallback_provider(
    previous: ET.Element, provider: str, now: datetime, days: int
) -> ET.Element:
    """Retain only currently airing/future cached programmes in the requested window."""
    cutoff = datetime.combine(
        now.astimezone(ATHENS).date() + timedelta(days=days), dt_time.min, tzinfo=ATHENS
    )
    root = ET.Element("tv")
    channels = [
        channel for channel in previous.findall("channel")
        if channel.get("id") and provider_for_channel(channel.attrib["id"]) == provider
    ]
    known = {channel.attrib["id"] for channel in channels}
    root.extend(channels)
    seen = set()
    for programme in previous.findall("programme"):
        if programme.get("channel") not in known:
            continue
        try:
            start = datetime.strptime(programme.attrib["start"], "%Y%m%d%H%M%S %z")
            stop = datetime.strptime(programme.attrib["stop"], "%Y%m%d%H%M%S %z")
        except (KeyError, ValueError):
            continue
        if start >= stop or stop <= now or start >= cutoff:
            continue
        # The previous file is normally sorted and de-duplicated by CI.
        key = (programme.attrib["channel"], start, stop)
        if key in seen:
            continue
        seen.add(key)
        root.append(programme)
    validate_provider(root, provider)
    return root


def merge_provider_xml(roots: list[ET.Element]) -> ET.ElementTree:
    tree, _ = build_xml("all", None, None)
    root = tree.getroot()
    channels = [node for source in roots for node in source.findall("channel")]
    programmes = [node for source in roots for node in source.findall("programme")]
    ids = {node.attrib["id"] for node in channels}
    if not channels or not programmes:
        raise ValueError("Refusing to publish an empty EPG")
    if len(ids) != len(channels):
        raise ValueError("Duplicate XMLTV channel IDs across providers")
    if any(node.get("channel") not in ids for node in programmes):
        raise ValueError("Programmes reference unknown channels")
    programmes.sort(key=lambda node: (node.get("start", ""), node.get("channel", "")))
    root.extend(channels)
    root.extend(programmes)
    return tree


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        selected = PROVIDERS if args.source == "all" else (args.source,)
        fresh: dict[str, ET.Element] = {}
        failed: dict[str, Exception] = {}
        partial: dict[str, tuple[str, ...]] = {}
        skipped = 0
        with ThreadPoolExecutor(max_workers=len(selected)) as pool:
            futures = {provider: pool.submit(fetch_provider_xml, provider, args)
                       for provider in selected}
            for provider, future in futures.items():
                try:
                    root, count, missing_dates = future.result()
                    fresh[provider] = root
                    skipped += count
                    if missing_dates:
                        partial[provider] = missing_dates
                except Exception as exc:
                    failed[provider] = exc
                    LOG.warning("%s FAILED: %s", provider, exc, exc_info=True)

        # A single-provider request must succeed; an all-provider outage must
        # never overwrite or republish the previous EPG.
        if not fresh:
            raise RuntimeError("No selected provider returned usable fresh XMLTV")

        recovered: dict[str, ET.Element] = {}
        if failed:
            previous = read_fallback(args.fallback)
            now = datetime.now(ATHENS)
            for provider in failed:
                if previous is not None:
                    try:
                        recovered[provider] = fallback_provider(previous, provider, now, args.days)
                        LOG.warning(
                            "%s: USING FALLBACK (%s programmes; horizon may be shorter)",
                            provider, len(recovered[provider].findall("programme")),
                        )
                    except (ValueError, KeyError) as exc:
                        LOG.warning("%s: fallback unusable: %s", provider, exc)
                if provider not in recovered:
                    LOG.warning("%s: OMITTED (no usable fallback)", provider)

        roots = [fresh.get(provider, recovered.get(provider)) for provider in selected]
        tree = merge_provider_xml([root for root in roots if root is not None])
        ids = [node.attrib["id"] for node in tree.getroot().findall("channel")]
        ET.indent(tree, space="  ")
        write_xml_atomic(tree, args.output)
        write_channel_ids(ids, args.channel_ids_output)
        state = "DEGRADED" if failed or partial else "SUCCESS"
        LOG.info(
            "%s: fresh=%s fallback=%s omitted=%s partial=%s channels=%s programmes=%s skipped=%s output=%s",
            state, ",".join(fresh) or "-", ",".join(recovered) or "-",
            ",".join(p for p in failed if p not in recovered) or "-",
            ",".join(partial) or "-",
            len(ids), len(tree.getroot().findall("programme")), skipped,
            Path(args.output).resolve(),
        )
        return 0
    except Exception as exc:
        LOG.exception("EPG generation failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

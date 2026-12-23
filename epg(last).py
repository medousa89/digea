#!/usr/bin/env python3
"""Combined DIGEA + MagentaTV XMLTV generator.

MagentaTV API/data model follows Shadow-GR-Official/magentatv-epg:
https://www.magentatv.gr/api/channels/schedule
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import tempfile
import time
import unicodedata
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import date, datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

import requests

BASE_URL = "https://www.digea.gr"
API_AREAS = BASE_URL + "/el/api/epg/get-perioxes"
API_CHANNELS = BASE_URL + "/el/api/epg/get-channels"
API_EVENTS = BASE_URL + "/el/api/epg/get-events"
MAGENTA_BASE_URL = "https://www.magentatv.gr"
MAGENTA_API = MAGENTA_BASE_URL + "/api/channels/schedule"
MAGENTA_CHANNELS_JSON = "https://raw.githubusercontent.com/Shadow-GR-Official/magentatv-epg/main/channels.json"
ATHENS = ZoneInfo("Europe/Athens")
UTC = timezone.utc
DEFAULT_OUTPUT = "epg.xml"
LOG = logging.getLogger("epg")


def make_session(referer: str) -> requests.Session:
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (compatible; CombinedXMLTV/1.0)",
        "Accept": "application/json, text/plain, */*",
        "Referer": referer,
    })
    return session


def extract_list(data: Any, *keys: str) -> list:
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in keys:
            if isinstance(data.get(key), list):
                return data[key]
    raise ValueError("Unexpected API response structure")


def request_json(session: requests.Session, method: str, url: str,
                 *, params: dict | None = None, data: dict | None = None,
                 retries: int = 3, delay: float = 2.0) -> Any:
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            response = session.request(method, url, params=params, data=data, timeout=(20, 60))
            response.raise_for_status()
            if not response.text.strip():
                raise ValueError(f"Empty response from {url}")
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < retries:
                LOG.warning("Request failed (%s/%s): %s; retrying in %ss", attempt, retries, exc, delay)
                time.sleep(delay)
    raise RuntimeError(f"Unable to retrieve JSON from {url}: {last_error}") from last_error


def channel_name_to_latin(value: Any) -> str:
    """Keep the uploaded DIGEA implementation's ID conversion unchanged."""
    greek = {
        "α":"a", "β":"v", "γ":"g", "δ":"d", "ε":"e", "ζ":"z",
        "η":"i", "θ":"th", "ι":"i", "κ":"k", "λ":"l", "μ":"m",
        "ν":"n", "ξ":"x", "ο":"o", "π":"p", "ρ":"r", "σ":"s",
        "ς":"s", "τ":"t", "υ":"y", "φ":"f", "χ":"ch", "ψ":"ps", "ω":"o"
    }
    text = unicodedata.normalize("NFD", str(value).lower())
    text = "".join(c for c in text if unicodedata.category(c) != "Mn")
    text = "".join(greek.get(c, c) for c in text)
    text = re.sub(r"[^a-z0-9]+", ".", text).strip("_")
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


def fetch_digea(days: int) -> tuple[list[dict], list[dict]]:
    session = make_session(BASE_URL + "/")
    channel_data = request_json(session, "GET", API_CHANNELS)
    channels = extract_list(channel_data, "data", "channels", "results")
    # Match the uploaded base file: all areas, unique source IDs.
    unique: dict[str, dict] = {}
    for ch in channels:
        if ch.get("id") is not None:
            unique[str(ch["id"])] = ch
    channels = list(unique.values())
    if not channels:
        raise RuntimeError("DIGEA returned no channels")

    all_events: dict[tuple[str, str], dict] = {}
    today = datetime.now(ATHENS).date()
    for offset in range(days):
        day = today + timedelta(days=offset)
        date_text = day.strftime("%Y-%m-%d")
        LOG.info("DIGEA events: %s", date_text)
        data = request_json(session, "POST", API_EVENTS,
                            data={"action": "get_events", "date": date_text})
        events = extract_list(data, "data", "events", "results")
        for index, event in enumerate(events):
            key = (str(event.get("channel_id")), str(event.get("event_id") or index))
            all_events[key] = event
        LOG.info("  %s events", len(events))
    return channels, list(all_events.values())


def fetch_magenta(days: int) -> list[dict]:
    """Use the repository's exact endpoint, query names and response structure."""
    session = make_session(MAGENTA_BASE_URL + "/")
    # Match the upstream warm-up request/session behaviour.
    try:
        session.get(MAGENTA_BASE_URL, timeout=20)
    except requests.RequestException as exc:
        LOG.warning("Magenta warm-up request failed (continuing): %s", exc)

    channels_by_id: dict[str, dict] = {}
    # Upstream loops over UTC calendar-day windows and sends epoch seconds.
    utc_today = datetime.now(UTC).date()
    for offset in range(days):
        day = utc_today + timedelta(days=offset)
        start = datetime.combine(day, dt_time.min, tzinfo=UTC)
        end = datetime.combine(day, dt_time(23, 59, 59), tzinfo=UTC)
        params = {"locale": "el", "from": int(start.timestamp()), "to": int(end.timestamp())}
        LOG.info("MagentaTV schedule: %s", day.isoformat())
        data = request_json(session, "GET", MAGENTA_API, params=params, retries=5, delay=5)
        stripes = data.get("stripes") if isinstance(data, dict) else None
        raw_channels = stripes.get("channels") if isinstance(stripes, dict) else None
        if not isinstance(raw_channels, list):
            raise ValueError("MagentaTV response has no stripes.channels list")
        day_programmes = 0
        for ch in raw_channels:
            if not isinstance(ch, dict) or ch.get("type") != "channel" or not ch.get("guid"):
                continue
            guid = str(ch["guid"]).strip()
            if not guid:
                continue
            name = ch.get("title") or ch.get("callSign") or guid
            logos = ch.get("logos") or {}
            logo = logos.get("square") or logos.get("wide") or ""
            if guid not in channels_by_id:
                channels_by_id[guid] = {"id": guid, "name": name, "logo": logo, "items": {}}
            else:
                if not channels_by_id[guid]["name"]:
                    channels_by_id[guid]["name"] = name
                if not channels_by_id[guid]["logo"]:
                    channels_by_id[guid]["logo"] = logo
            for program in ch.get("items") or []:
                if not isinstance(program, dict):
                    continue
                start_time, end_time = program.get("startTime"), program.get("endTime")
                title = program.get("title")
                program_id = program.get("programGuid") or program.get("guid")
                if not program_id:
                    program_id = f"{start_time}|{end_time}|{title}"
                # Stable deduplication mirrors upstream programGuid/guid fallback.
                channels_by_id[guid]["items"][str(program_id)] = {
                    "title": title,
                    "startTime": start_time,
                    "endTime": end_time,
                    "description": program.get("description"),
                    "genres": program.get("genres"),
                }
                day_programmes += 1
        LOG.info("  %s channels, %s programmes", len(raw_channels), day_programmes)
        if offset < days - 1:
            time.sleep(1.2)

    result = []
    for channel in channels_by_id.values():
        items = list(channel["items"].values())
        items.sort(key=lambda item: item.get("startTime") or "")
        channel["items"] = items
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
    # Magenta timestamps must carry an explicit UTC offset (Z or +/-HH:MM).
    # Do not silently guess the timezone if the upstream response omits it.
    start_dt = datetime.fromisoformat(str(program["startTime"]).replace("Z", "+00:00"))
    stop_dt = datetime.fromisoformat(str(program["endTime"]).replace("Z", "+00:00"))
    if start_dt.tzinfo is None or stop_dt.tzinfo is None:
        raise ValueError("Magenta timestamp has no timezone offset; refusing to guess")
    if stop_dt <= start_dt:
        raise ValueError("programme stop must be after start")
    start = xmltv_time(start_dt)
    stop = xmltv_time(stop_dt)
    node = ET.SubElement(root, "programme", {"channel": xml_id, "start": start, "stop": stop})
    ET.SubElement(node, "title", {"lang": "el"}).text = program.get("title") or "No title"
    if program.get("description"):
        ET.SubElement(node, "desc", {"lang": "el"}).text = program["description"]
    genres = program.get("genres") or []
    if isinstance(genres, str):
        genres = [genres]
    if isinstance(genres, list):
        for genre in dict.fromkeys(g for g in genres if g):
            ET.SubElement(node, "category", {"lang": "el"}).text = str(genre)


def build_xml(source: str, digea: tuple[list[dict], list[dict]] | None,
              magenta: list[dict] | None) -> tuple[ET.ElementTree, dict]:
    root = ET.Element("tv", {
        "generator-info-name": "DIGEA + MagentaTV XMLTV Generator",
        "generator-info-url": "https://github.com/Shadow-GR-Official/magentatv-epg",
    })
    channel_ids: set[str] = set()
    channel_count = programme_count = skipped = 0
    digea_map: dict[str, str] = {}

    if source in ("digea", "all") and digea is not None:
        channels, events = digea
        digea_map = build_channel_id_map(channels)
        for ch in channels:
            xml_id = digea_map[str(ch["id"])]
            if xml_id in channel_ids:
                raise ValueError(f"Duplicate DIGEA XML channel ID: {xml_id}")
            channel_ids.add(xml_id)
            add_digea_channel(root, ch, xml_id)
            channel_count += 1
        valid = set(digea_map)
        for event in sorted(events, key=lambda e: (str(e.get("channel_id")), str(e.get("actual_time")))):
            source_id = str(event.get("channel_id"))
            if source_id not in valid or not event.get("actual_time") or not event.get("end_time"):
                skipped += 1
                continue
            add_digea_programme(root, event, digea_map[source_id])
            programme_count += 1

    if source in ("magenta", "all") and magenta is not None:
        # Magenta XMLTV IDs are based on the visible channel name, not the
        # provider's opaque XTV/GUID identifier. Keep the required .magenta
        # namespace suffix and make repeated names deterministic and unique.
        magenta_name_counts: dict[str, int] = defaultdict(int)
        for ch in magenta:
            source_id = str(ch.get("id") or "").strip()
            if not source_id:
                continue
            display_name = str(ch.get("name") or source_id).strip()
            base_name = channel_name_to_latin(display_name)
            magenta_name_counts[base_name] += 1
            if magenta_name_counts[base_name] == 1:
                xml_id = base_name + ".magenta"
            else:
                # Include the original provider ID only when names collide.
                safe_source_id = re.sub(r"[^A-Za-z0-9._-]+", ".", source_id).strip(".")
                xml_id = f"{base_name}_{safe_source_id}.magenta"
            if xml_id in channel_ids:
                raise ValueError(f"Duplicate MagentaTV XML channel ID: {xml_id}")
            channel_ids.add(xml_id)
            add_magenta_channel(root, ch, xml_id)
            channel_count += 1
            for program in ch.get("items") or []:
                if not program.get("startTime") or not program.get("endTime"):
                    skipped += 1
                    continue
                try:
                    add_magenta_programme(root, program, xml_id)
                    programme_count += 1
                except (ValueError, TypeError, KeyError) as exc:
                    LOG.warning("Skipping invalid Magenta programme (%s): %s", source_id, exc)
                    skipped += 1

    # Deterministic output order: channels first, then programmes chronologically.
    channel_nodes = [n for n in root if n.tag == "channel"]
    programme_nodes = [n for n in root if n.tag == "programme"]
    programme_nodes.sort(key=lambda n: (n.attrib.get("start", ""), n.attrib.get("channel", "")))
    root[:] = channel_nodes + programme_nodes

    ids = [node.attrib["id"] for node in root.findall("channel")]
    if len(ids) != len(set(ids)):
        raise AssertionError("Duplicate XMLTV channel IDs detected")
    programme_ids = {node.attrib["id"] for node in root.findall("channel")}
    dangling = [p.attrib.get("channel") for p in root.findall("programme") if p.attrib.get("channel") not in programme_ids]
    if dangling:
        raise AssertionError(f"Programmes reference missing channels: {dangling[:5]}")
    return ET.ElementTree(root), {
        "channels": channel_count, "programmes": programme_count,
        "skipped": skipped, "channel_ids": ids, "digea_id_map": digea_map,
    }


def write_xml_atomic(tree: ET.ElementTree, output: str) -> None:
    path = Path(output).expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            tree.write(handle, encoding="utf-8", xml_declaration=True)
            handle.flush()
            os.fsync(handle.fileno())
        # Parse before replacing the previous output.
        ET.parse(temp_name)
        os.replace(temp_name, path)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate a combined DIGEA + MagentaTV XMLTV EPG")
    parser.add_argument("--source", choices=("digea", "magenta", "all"), default="all")
    parser.add_argument("--days", type=int, default=7, help="Number of days (1-14; default: 7)")
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    if not 1 <= args.days <= 14:
        parser.error("--days must be between 1 and 14")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    try:
        digea_data = fetch_digea(args.days) if args.source in ("digea", "all") else None
        magenta_data = fetch_magenta(args.days) if args.source in ("magenta", "all") else None
        tree, stats = build_xml(args.source, digea_data, magenta_data)
        ET.indent(tree, space="  ")
        write_xml_atomic(tree, args.output)
        LOG.info("SUCCESS: source=%s days=%s channels=%s programmes=%s skipped=%s output=%s",
                 args.source, args.days, stats["channels"], stats["programmes"], stats["skipped"],
                 Path(args.output).resolve())
        return 0
    except Exception as exc:
        LOG.exception("EPG generation failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

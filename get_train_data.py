import csv
import datetime
import io
import json
import logging
import os
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

from get_delays import get_delays
from logger_config import setup_logging
from save_to_postgres import save_data

GTFS_URL = "https://mkuran.pl/gtfs/polish_trains.zip"
GTFS_USER_AGENT = "Mozilla/5.0 (compatible; PKPIntercityDelayPipeline/1.0)"

GTFS_CATEGORY_MAP = {
    "IC_EIP": "EIP",
    "IC_EIC": "EIC",
    "IC_IC": "IC",
    "IC_TLK": "TLK",
    "IC_EC": "IC",
    "IC_MP": "TLK",
}


def create_github_issue(title: str, body: str, logger: logging.Logger):
    """Tworzy issue na GitHubie, używając GITHUB_TOKEN z environment variables."""
    token = os.environ.get("GITHUB_TOKEN")
    repo = os.environ.get("GITHUB_REPOSITORY") or os.environ.get("GITHUB_REPO")

    if not token or not repo:
        logger.warning("Brak GITHUB_TOKEN lub GITHUB_REPOSITORY. Pominięto tworzenie Issue na GitHubie.")
        return

    url = f"https://api.github.com/repos/{repo}/issues"
    headers = {
        "Authorization": f"token {token}",
        "Accept": "application/vnd.github.v3+json",
        "User-Agent": "Python-urllib",
    }
    data = json.dumps({
        "title": title,
        "body": body,
        "labels": ["bug", "scraper-error"],
    }).encode("utf-8")

    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req) as response:
            if response.status == 201:
                res_body = json.loads(response.read().decode("utf-8"))
                logger.info(f"Pomyślnie utworzono Issue na GitHubie: {res_body.get('html_url')}")
    except urllib.error.URLError as e:
        logger.error(f"Nie udało się utworzyć Issue na GitHubie: {e}")


def _extract_train_number(trip_short_name: str, plk_train_number: str) -> str:
    """
    Wyodrębnia numer pociągu bez drugiej części po ukośniku (np. '3120/1 Karłowicz' -> '3120',
    '110 Silesia' -> '110'), zgodnie z formatem zapisywanym dotychczas w bazie danych.
    """
    short_raw = (trip_short_name or "").strip()
    if short_raw:
        first_token = short_raw.split()[0]
        candidate = first_token.split("/", 1)[0].strip()
        if candidate.isdigit():
            return candidate

    plk_raw = (plk_train_number or "").strip()
    if plk_raw:
        return plk_raw.split("/", 1)[0].strip()

    return ""


def _split_trip_leg(trip_id: str) -> tuple[str, int]:
    """Rozdziela identyfikator wieloodcinkowy (np. 'PLK_IC_2026_123_LEG1' -> ('PLK_IC_2026_123', 1))."""
    if "_LEG" in trip_id:
        base_id, leg_str = trip_id.rsplit("_LEG", 1)
        if leg_str.isdigit():
            return base_id, int(leg_str)
    return trip_id, 0


def parse_gtfs_zip(zip_source, target_date: datetime.date, logger: logging.Logger) -> list:
    """
    Parsuje strumieniowo archiwum GTFS (polish_trains.zip) i zwraca listę słowników
    pociągów PKP Intercity kursujących w dniu target_date.
    Dla kursów wieloodcinkowych (_LEG0/_LEG1 z częściowym ZKA) zachowuje kurs tylko jeśli
    ma odcinek kolejowy, ale stacje początkową/końcową wyznacza po całej złożonej trasie.
    """
    target_date_compact = target_date.strftime("%Y%m%d")
    target_date_iso = target_date.strftime("%Y-%m-%d")

    with zipfile.ZipFile(zip_source, "r") as zf:
        # 1. Aktywne service_id na dany dzień z calendar_dates.txt
        active_services = set()
        with zf.open("calendar_dates.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                if row.get("date") == target_date_compact and row.get("exception_type") == "1":
                    active_services.add(row["service_id"])

        logger.info(f"Znaleziono {len(active_services)} aktywnych service_id w GTFS na dzień {target_date_iso}.")

        # 2. Aktywne pociągi PKP IC z trips.txt (grupowanie odcinków _LEG0/_LEG1 po bazowym trip_id)
        active_base_trips = {}
        all_ic_trip_legs = {}
        with zf.open("trips.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                trip_id = row.get("trip_id", "")
                route_id = row.get("route_id", "")
                if not trip_id.startswith("PLK_IC_"):
                    continue
                if row.get("service_id") not in active_services:
                    continue

                base_id, leg_idx = _split_trip_leg(trip_id)
                all_ic_trip_legs[trip_id] = (base_id, leg_idx)

                if route_id.endswith("_BUS"):
                    continue

                category = GTFS_CATEGORY_MAP.get(route_id)
                if not category:
                    continue

                number = _extract_train_number(
                    row.get("trip_short_name", ""),
                    row.get("plk_train_number", ""),
                )
                if not number:
                    continue

                if base_id not in active_base_trips:
                    active_base_trips[base_id] = {
                        "number": number,
                        "category": category,
                        "name": (row.get("plk_train_name") or "").strip(),
                        "headsign": (row.get("trip_headsign") or "").strip(),
                    }

        # Zostawiamy tylko legi (również _BUS) należące do kursów posiadających odcinek kolejowy
        kept_trip_legs = {
            tid: (base_id, leg_idx)
            for tid, (base_id, leg_idx) in all_ic_trip_legs.items()
            if base_id in active_base_trips
        }

        logger.info(f"Znaleziono {len(active_base_trips)} aktywnych kursów PKP IC (kolejowych) na dzień {target_date_iso}.")
        if not active_base_trips:
            return []

        # 3. Mapa stacji (stop_id -> (stop_name, country)) z stops.txt
        stops_map = {}
        with zf.open("stops.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                stops_map[row["stop_id"]] = (
                    (row.get("stop_name") or "").strip(),
                    (row.get("country") or "").strip().upper(),
                )

        # 4. Wyznaczenie pierwszego i ostatniego przystanku po (leg_idx, stop_sequence) ze stop_times.txt
        trip_endpoints = {}
        with zf.open("stop_times.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                trip_id = row.get("trip_id")
                leg_info = kept_trip_legs.get(trip_id)
                if leg_info is None:
                    continue
                base_id, leg_idx = leg_info
                order_key = (leg_idx, int(row["stop_sequence"]))
                stop_id = row["stop_id"]
                if base_id not in trip_endpoints:
                    trip_endpoints[base_id] = [order_key, stop_id, order_key, stop_id]
                else:
                    ep = trip_endpoints[base_id]
                    if order_key < ep[0]:
                        ep[0] = order_key
                        ep[1] = stop_id
                    if order_key > ep[2]:
                        ep[2] = order_key
                        ep[3] = stop_id

    result_list = []
    seen_numbers = set()

    for base_id, info in active_base_trips.items():
        number = info["number"]
        if number in seen_numbers:
            continue
        seen_numbers.add(number)

        ep = trip_endpoints.get(base_id)
        if ep:
            start_name, start_country = stops_map.get(ep[1], ("", ""))
            end_name, end_country = stops_map.get(ep[3], ("", ""))
        else:
            start_name, start_country = "", ""
            end_name, end_country = info["headsign"], ""

        is_domestic = (start_country == "PL" and end_country == "PL")

        result_list.append({
            "domestic": "Krajowy" if is_domestic else "Międzyn.",
            "number": number,
            "category": info["category"],
            "name": info["name"],
            "from": start_name,
            "to": end_name,
            "occupancy": None,
            "date": target_date_iso,
        })

    logger.info(f"Pobrano łącznie podstawowe dane z GTFS dla {len(result_list)} unikalnych pociągów.")
    return result_list


def get_train_data(target_date: datetime.date, logger: logging.Logger, max_retries: int = 3) -> list:
    """
    Pobiera archiwum GTFS (polish_trains.zip) i wyciąga listę pociągów PKP Intercity
    kursujących w dniu target_date.
    """
    logger.info(f"Rozpoczęto pobieranie podstawowych danych o pociągach z GTFS na dzień: {target_date}")

    req = urllib.request.Request(GTFS_URL, headers={"User-Agent": GTFS_USER_AGENT})

    for attempt in range(1, max_retries + 1):
        try:
            logger.info(f"Pobieranie archiwum GTFS (próba {attempt}/{max_retries}): {GTFS_URL}")
            with tempfile.TemporaryFile() as tmp_file:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    shutil.copyfileobj(resp, tmp_file)
                tmp_file.seek(0)
                return parse_gtfs_zip(tmp_file, target_date, logger)
        except Exception as e:
            logger.error(f"Błąd podczas pobierania/parsowania GTFS (próba {attempt}/{max_retries}): {e}")
            if attempt < max_retries:
                time.sleep(3)
            else:
                logger.critical(f"Krytyczny błąd pobierania danych GTFS po {max_retries} próbach.")
                create_github_issue(
                    title=f"Błąd pobierania danych GTFS dla {target_date}",
                    body=f"Nie udało się pobrać lub sparsować {GTFS_URL} dla daty {target_date} po {max_retries} próbach.\n\nBłąd: {e}",
                    logger=logger,
                )
                return []


if __name__ == "__main__":
    load_dotenv()

    # 1. Konfiguracja loggera
    logger = setup_logging()

    logger.info("=" * 50)
    logger.info("ROZPOCZĘTO PROCES SCRAPOWANIA")
    logger.info("=" * 50)

    # 2. Pobranie danych podstawowych z GTFS
    warsaw_timezone = ZoneInfo("Europe/Warsaw")
    now = datetime.datetime.now(warsaw_timezone)
    today = now.date()
    train_data_wo_delays = get_train_data(today, logger)

    if not train_data_wo_delays:
        logger.warning("Nie udało się pobrać żadnych danych o pociągach. Zamykanie aplikacji.")
        sys.exit(0)

    # 3. Pobranie informacji o opóźnieniach
    logger.info("Rozpoczęto proces pobierania informacji o opóźnieniach...")
    data_with_delays = get_delays(train_data_wo_delays, logger)

    # 4. Zapis wyników do pliku JSON
    output_dir = "data"
    os.makedirs(output_dir, exist_ok=True)
    now_str = now.strftime("%Y-%m-%d-%H%M")
    output_filename = os.path.join(output_dir, f"train_data_{now_str}.json")
    logger.info(f"Zapisywanie wszystkich danych do pliku: {output_filename}")

    try:
        with open(output_filename, "w", encoding="utf-8-sig") as f:
            json.dump(data_with_delays, f, ensure_ascii=False, indent=4)
        logger.info("Zapisywanie danych do pliku JSON zakończone pomyślnie.")
    except IOError as e:
        logger.critical(f"Nie udało się zapisać pliku JSON: {e}")

    if os.environ.get("DRY_RUN") == "1":
        logger.info("Uruchomiono w trybie dry_run. Pomijanie wysyłania danych do Supabase.")
    else:
        logger.info("Rozpoczęto proces wysyłania danych do Supabase...")
        save_data(data_with_delays, logger)

    logger.info("=" * 50)
    logger.info("PROCES SCRAPOWANIA ZAKOŃCZONY")
    logger.info("=" * 50)

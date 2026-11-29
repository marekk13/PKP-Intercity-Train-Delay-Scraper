import datetime
import io
import logging
import zipfile

from get_train_data import _extract_train_number, parse_gtfs_zip


def _build_sample_gtfs_zip() -> io.BytesIO:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            "calendar_dates.txt",
            "date,service_id,exception_type\n"
            "20261129,PLK_1,1\n"
            "20261129,PLK_2,1\n"
            "20261130,PLK_OFF,1\n",
        )
        zf.writestr(
            "trips.txt",
            "trip_id,route_id,service_id,direction_id,shape_id,trip_short_name,trip_headsign,plk_category_code,plk_train_number,plk_train_name\n"
            "PLK_AR_2027_1,AR,PLK_1,,R1,55725,Czersk,Os,55725,\n"
            "PLK_IC_2026_1,IC_IC,PLK_1,,R2,3120/1 Karłowicz,Warszawa Wschodnia,IC,3120/1,KARŁOWICZ\n"
            "PLK_IC_2026_2,IC_EIP,PLK_1,,R3,1302/3,Kraków Główny,EIP,1302/3,\n"
            "PLK_IC_2026_3,IC_EC,PLK_2,,R4,117 Silesia,Warszawa Wschodnia,EC,41000/1,SILESIA\n"
            "PLK_IC_2026_4,IC_MP,PLK_2,,R5,94,Харків-Пасажирський,MP,22014,\n"
            "PLK_IC_2026_5,IC_IC_BUS,PLK_1,,,6703 ZKA,Kościan,IC,6703,ZKA\n"
            "PLK_IC_2026_6,IC_TLK,PLK_OFF,,R6,38170/1 Ustronie,Kołobrzeg,TLK,38170/1,USTRONIE\n"
            "PLK_IC_2026_7_LEG0,IC_EIC,PLK_1,,R7,44 Berlin-Warszawa-Express,Berlin Hauptbahnhof,EC/EIC,17008/9,BERLIN-WARSZAWA-EXPRESS\n"
            "PLK_IC_2026_7_LEG1,IC_EIC_BUS,PLK_1,,,44 Berlin-Warszawa-Express,Berlin Hauptbahnhof,EC/EIC,17008/9,BERLIN-WARSZAWA-EXPRESS\n",
        )
        zf.writestr(
            "stops.txt",
            "stop_id,stop_name,country\n"
            "S_KRK,Kraków Główny,PL\n"
            "S_WAW,Warszawa Wschodnia,PL\n"
            "S_PRG,Praha hlavní nádraží,CZ\n"
            "S_CHM,Chełm,PL\n"
            "S_KHK,Харків-Пасажирський,UA\n"
            "S_FFO,Frankfurt (Oder),DE\n"
            "S_BER,Berlin Hauptbahnhof,DE\n",
        )
        zf.writestr(
            "stop_times.txt",
            "trip_id,stop_sequence,stop_id,arrival_time,departure_time\n"
            "PLK_IC_2026_1,2,S_WAW,10:00:00,10:00:00\n"
            "PLK_IC_2026_1,0,S_KRK,07:00:00,07:00:00\n"
            "PLK_IC_2026_2,0,S_WAW,08:00:00,08:00:00\n"
            "PLK_IC_2026_2,1,S_KRK,10:30:00,10:30:00\n"
            "PLK_IC_2026_3,0,S_PRG,06:00:00,06:00:00\n"
            "PLK_IC_2026_3,1,S_WAW,14:00:00,14:00:00\n"
            "PLK_IC_2026_4,0,S_CHM,18:00:00,18:00:00\n"
            "PLK_IC_2026_4,1,S_KHK,09:00:00,09:00:00\n"
            "PLK_IC_2026_7_LEG0,0,S_WAW,09:00:00,09:00:00\n"
            "PLK_IC_2026_7_LEG0,1,S_FFO,14:00:00,14:00:00\n"
            "PLK_IC_2026_7_LEG1,0,S_FFO,14:15:00,14:15:00\n"
            "PLK_IC_2026_7_LEG1,1,S_BER,15:30:00,15:30:00\n",
        )
    buf.seek(0)
    return buf


def test_extract_train_number():
    assert _extract_train_number("3120/1 Karłowicz", "3120/1") == "3120"
    assert _extract_train_number("1302/3", "1302/3") == "1302"
    assert _extract_train_number("110 Silesia", "14008/9") == "110"
    assert _extract_train_number("44 Berlin-Warszawa-Express", "17008/9") == "44"
    assert _extract_train_number("94", "22014") == "94"
    assert _extract_train_number("", "86102/3") == "86102"


def test_parse_gtfs_zip_filters_and_maps_correctly():
    logger = logging.getLogger("test_gtfs")
    result = parse_gtfs_zip(_build_sample_gtfs_zip(), datetime.date(2026, 11, 29), logger)

    by_number = {r["number"]: r for r in result}
    assert set(by_number.keys()) == {"3120", "1302", "117", "94", "44"}

    assert by_number["3120"] == {
        "domestic": "Krajowy",
        "number": "3120",
        "category": "IC",
        "name": "KARŁOWICZ",
        "from": "Kraków Główny",
        "to": "Warszawa Wschodnia",
        "occupancy": None,
        "date": "2026-11-29",
    }
    assert by_number["1302"]["category"] == "EIP"
    assert by_number["1302"]["name"] == ""
    assert by_number["1302"]["domestic"] == "Krajowy"

    # IC_EC -> IC, zagraniczny
    assert by_number["117"]["category"] == "IC"
    assert by_number["117"]["domestic"] == "Międzyn."
    assert by_number["117"]["from"] == "Praha hlavní nádraží"
    assert by_number["117"]["to"] == "Warszawa Wschodnia"

    # IC_MP -> TLK, zagraniczny
    assert by_number["94"]["category"] == "TLK"
    assert by_number["94"]["domestic"] == "Międzyn."

    # Wieloodcinkowy (_LEG0 kolej + _LEG1 ZKA) -> pełna relacja Warszawa -> Berlin
    assert by_number["44"]["category"] == "EIC"
    assert by_number["44"]["from"] == "Warszawa Wschodnia"
    assert by_number["44"]["to"] == "Berlin Hauptbahnhof"
    assert by_number["44"]["domestic"] == "Międzyn."

#!/usr/bin/env python3
"""Merge state-level provinces into big regions (DEV-ONLY).

Aahil (2026-12-27): "simplify the provinces there's so many
provinces fr it's gonna be so hard" -> merge states into big
regions. 745 provinces (599 states in 26 countries) become ~296
(150 regions + 146 unsubdivided countries).

Run ONCE against the state-level data (data/provinces.json with
states, data/map_polygons.json with state polygons):

    python tools/generate_regions.py

Outputs (committed):
  data/provinces.json          {parent: {subregion, capital,
                                states=[region names]}}
  data/map_polygons.json       region entries with dissolved
                               outlines (internal state borders
                               removed by directed-edge cancelling)
  data/province_adjacency.json region adjacency = union of
                               member-state adjacency, translated
  data/region_members.json     {regions: {region: {parent,
                               members=[old states]}},
                               old_to_region, member_adjacency}
                               — the live-migration mapping
  province_areas.json          region area = sum of member areas

Re-running after generation is a verified no-op (the state-level
source is gone; regenerate it with tools/generate_states.py from
git history if the groupings below ever change).

Groupings: geographically contiguous, roughly balanced, famous
names kept (Bavaria, Saxony, Brandenburg, Silesia, Andalusia,
Veneto, Liguria, Piedmont, Corsica, Scotland, Wales...). Bot
partition lines are respected: Prussia = Brandenburg + East
Prussia + Greater Poland; German Empire = rest of Germany +
Pomerania + Silesia; Commonwealth = Central/Eastern/Lesser
Poland; Naples = Southern Italy; Venice = Veneto; Genoa =
Liguria + Corsica; Savoy = Piedmont + Sardinia; Granada =
Andalusia; Egypt = all five Egypt regions (Mamluk Levant stays
outside Egypt); Nejd excludes the Hejaz (Ottoman historic).
"""
import json
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# parent -> {region bare name: [member state bare names]}
# Canonical province name is "<region> (<parent>)".
GROUPS = {
    "Germany": {
        "Bavaria": ["Bavaria"],
        "Baden-Württemberg": ["Baden-Württemberg"],
        "Rhineland": ["North Rhine-Westphalia",
                      "Rhineland-Palatinate", "Saarland"],
        "Central Germany": ["Hesse", "Thuringia"],
        "Saxony": ["Saxony", "Saxony-Anhalt"],
        "Brandenburg": ["Brandenburg", "Berlin"],
        "Hanover": ["Lower Saxony", "Bremen", "Hamburg",
                    "Schleswig-Holstein", "Mecklenburg"],
    },
    "United States": {
        "Northeast": ["Maine", "New Hampshire", "Vermont",
                      "Massachusetts", "Rhode Island",
                      "Connecticut", "New York", "New Jersey",
                      "Pennsylvania"],
        "Southeast": ["Delaware", "Maryland", "Virginia",
                      "West Virginia", "Kentucky", "Tennessee",
                      "North Carolina", "South Carolina",
                      "Georgia", "Florida", "Alabama",
                      "Mississippi"],
        "Midwest": ["Ohio", "Michigan", "Indiana", "Illinois",
                    "Wisconsin", "Minnesota", "Iowa", "Missouri"],
        "Texas": ["Texas", "Oklahoma", "Arkansas", "Louisiana"],
        "Great Plains": ["North Dakota", "South Dakota",
                         "Nebraska", "Kansas"],
        "Mountain West": ["Montana", "Wyoming", "Colorado",
                          "Utah", "Nevada", "Idaho", "Arizona",
                          "New Mexico"],
        "Pacific": ["California", "Oregon", "Washington",
                    "Hawaii"],
        "Alaska": ["Alaska"],
    },
    "Russia": {
        "Northwest Russia": ["Leningrad", "Saint Petersburg",
                             "Novgorod", "Pskov", "Karelia",
                             "Murmansk", "Arkhangelsk",
                             "Nenets Autonomous Okrug",
                             "Komi Republic", "Vologda",
                             "Kaliningrad"],
        "Moscow Region": ["Moscow", "Tver", "Yaroslavl",
                          "Kostroma", "Ivanovo", "Vladimir",
                          "Ryazan", "Tula", "Kaluga", "Bryansk",
                          "Oryol", "Kursk", "Belgorod",
                          "Voronezh", "Tambov", "Lipetsk",
                          "Smolensk"],
        "Volga": ["Nizhny Novgorod", "Kirov", "Mari El Republic",
                  "Chuvash Republic", "Republic of Mordovia",
                  "Penza", "Ulyanovsk", "Samara", "Saratov",
                  "Volgograd", "Astrakhan",
                  "Republic of Kalmykia",
                  "Republic of Tatarstan", "Bashkortostan",
                  "Udmurt Republic"],
        "Caucasus": ["Rostov", "Krasnodar Krai",
                     "Republic of Adygea", "Stavropol Krai",
                     "Karachay-Cherkess Republic",
                     "Kabardino-Balkaria",
                     "Republic of North Ossetia-Alania",
                     "Republic of Ingushetia",
                     "Chechen Republic",
                     "Republic of Dagestan",
                     "Autonomous Republic of Crimea",
                     "Sevastopol"],
        "Urals": ["Perm Krai", "Sverdlovsk", "Chelyabinsk",
                  "Kurgan", "Tyumen",
                  "Khanty-Mansi Autonomous Okrug",
                  "Yamalo-Nenets Autonomous Okrug", "Orenburg"],
        "West Siberia": ["Omsk", "Novosibirsk", "Tomsk",
                         "Kemerovo", "Altai Republic",
                         "Republic of Khakassia", "Tuva Republic"],
        "East Siberia": ["Krasnoyarsk Krai", "Irkutsk",
                         "Republic of Buryatia",
                         "Zabaykalsky Krai", "Sakha Republic"],
        "Far East": ["Amur", "Jewish", "Khabarovsk Krai",
                     "Primorsky Krai", "Sakhalin", "Magadan",
                     "Kamchatka Krai",
                     "Chukotka Autonomous Okrug"],
    },
    "China": {
        "North China": ["Beijing", "Tianjin", "Hebei", "Shanxi",
                        "Inner Mongolia"],
        "Manchuria": ["Heilongjiang", "Jilin", "Liaoning"],
        "East China": ["Shandong", "Jiangsu", "Shanghai",
                       "Anhui", "Zhejiang", "Fujian", "Jiangxi"],
        "Central China": ["Henan", "Hubei", "Hunan"],
        "South China": ["Guangdong", "Guangxi", "Hainan",
                        "Paracel Islands"],
        "Southwest China": ["Chongqing", "Sichuan", "Guizhou",
                            "Yunnan", "Tibet"],
        "Northwest China": ["Shaanxi", "Gansu", "Ningxia",
                            "Qinghai", "Xinjiang"],
    },
    "India": {
        "North India": ["Delhi", "Haryana", "Punjab",
                        "Himachal Pradesh", "Uttarakhand",
                        "Uttar Pradesh", "Rajasthan",
                        "Jammu and Kashmir", "Ladakh",
                        "Chandigarh"],
        "Central India": ["Madhya Pradesh", "Chhattisgarh"],
        "West India": ["Gujarat", "Maharashtra", "Goa",
                       "Dadra and Nagar Haveli and Daman and Diu"],
        "East India": ["Bihar", "Jharkhand", "Odisha",
                       "West Bengal", "Sikkim"],
        "Northeast India": ["Assam", "Arunachal Pradesh",
                            "Manipur", "Meghalaya", "Mizoram",
                            "Nagaland", "Tripura"],
        "South India": ["Andhra Pradesh", "Telangana",
                        "Karnataka", "Kerala", "Tamil Nadu",
                        "Puducherry",
                        "Andaman and Nicobar Islands",
                        "Lakshadweep"],
    },
    "Brazil": {
        "North Brazil": ["Acre", "Amazonas", "Roraima",
                         "Rondônia", "Pará", "Amapá", "Tocantins"],
        "Northeast Brazil": ["Maranhão", "Piauí", "Ceará",
                             "Rio Grande do Norte", "Paraíba",
                             "Pernambuco", "Alagoas", "Sergipe",
                             "Bahia"],
        "Central Brazil": ["Mato Grosso", "Mato Grosso do Sul",
                           "Goiás", "Federal"],
        "Southeast Brazil": ["Minas Gerais", "Espírito Santo",
                             "Rio de Janeiro", "São Paulo"],
        "South Brazil": ["Paraná", "Santa Catarina",
                         "Rio Grande do Sul"],
    },
    "Canada": {
        "Atlantic Canada": ["New Brunswick", "Nova Scotia",
                            "Prince Edward Island",
                            "Newfoundland and Labrador"],
        "Quebec": ["Quebec"],
        "Ontario": ["Ontario"],
        "Prairies": ["Manitoba", "Saskatchewan", "Alberta"],
        "British Columbia": ["British Columbia"],
        "Northern Canada": ["Yukon", "Northwest Territories",
                            "Nunavut"],
    },
    "Australia": {
        "Western Australia": ["Western Australia"],
        "Northern Australia": ["Northern Territory"],
        "Queensland": ["Queensland"],
        "New South Wales": ["New South Wales",
                            "Australian Capital Territory",
                            "Jervis Bay Territory",
                            "Lord Howe Island"],
        "Victoria": ["Victoria", "Tasmania",
                     "Macquarie Island"],
        "South Australia": ["South Australia"],
    },
    "France": {
        "Paris": ["Île-de-France", "Centre-Val de Loire"],
        "Northern France": ["Hauts-de-France", "Normandy"],
        "Western France": ["Brittany", "Pays de la Loire",
                           "Nouvelle-Aquitaine"],
        "Eastern France": ["Grand Est",
                           "Bourgogne-Franche-Comté"],
        "Southern France": ["Occitanie",
                            "Provence-Alpes-Côte-d'Azur",
                            "Auvergne-Rhône-Alpes"],
        "Corsica": ["Corsica"],
    },
    "United Kingdom": {
        "Scotland": ["Scotland"],
        "Wales": ["Wales"],
        "Northern Ireland": ["Northern Ireland"],
        "Northern England": ["North East", "North West",
                             "Yorkshire and the Humber"],
        "Southern England": ["Greater London", "South East",
                             "South West", "East",
                             "East Midlands", "West Midlands"],
    },
    "Spain": {
        "Northern Spain": ["Galicia", "Asturias", "Cantabria",
                           "Basque Country", "Foral de Navarra",
                           "La Rioja"],
        "Castile": ["Castile and León", "Castile-La Mancha",
                    "Madrid", "Extremadura"],
        "Catalonia": ["Catalonia", "Aragón"],
        "Valencia": ["Valenciana", "Balearic Islands"],
        "Andalusia": ["Andalusia", "Murcia", "Ceuta", "Melilla"],
        "Canary Islands": ["Canary Islands"],
    },
    "Italy": {
        "Piedmont": ["Piedmont", "Aosta Valley"],
        "Liguria": ["Liguria"],
        "Veneto": ["Veneto", "Friuli", "Trentino"],
        "Lombardy": ["Lombardy", "Emilia-Romagna"],
        "Central Italy": ["Tuscany", "Lazio", "Umbria",
                          "Marche"],
        "Southern Italy": ["Campania", "Calabria", "Apulia",
                           "Basilicata", "Abruzzo", "Molise"],
        "Sardinia": ["Sardinia"],
        "Sicily": ["Sicily"],
    },
    "Turkey": {
        "Western Turkey": ["Marmara", "Aegean"],
        "Central Anatolia": ["Central Anatolia",
                             "Mediterranean"],
        "Black Sea": ["Black Sea"],
        "Eastern Anatolia": ["Eastern Anatolia",
                             "Southeastern Anatolia"],
    },
    "Iran": {
        "Northwest Iran": ["East Azerbaijan", "West Azerbaijan",
                           "Ardabil", "Zanjan", "Gilan"],
        "Tehran": ["Tehran", "Alborz", "Qazvin", "Qom",
                   "Markazi", "Hamadan"],
        "Northeast Iran": ["Golestan", "Mazandaran", "Semnan",
                           "North Khorasan", "Razavi Khorasan",
                           "South Khorasan"],
        "Western Iran": ["Kurdistan", "Kermanshah", "Ilam",
                         "Lorestan", "Khuzestan",
                         "Chaharmahal and Bakhtiari",
                         "Kohgiluyeh and Boyer-Ahmad"],
        "Southern Iran": ["Fars", "Bushehr", "Hormozgan"],
        "Eastern Iran": ["Isfahan", "Yazd", "Kerman",
                         "Sistan and Baluchestan"],
    },
    "Iraq": {
        "Kurdistan": ["Duhok", "Erbil", "Sulaymaniyah",
                      "Kirkuk"],
        "Northern Iraq": ["Nineveh", "Saladin", "Diyala"],
        "Central Iraq": ["Baghdad", "Babylon", "Karbala",
                         "Najaf", "Al-Qādisiyyah", "Wasit",
                         "Al Anbar"],
        "Southern Iraq": ["Basra", "Maysan", "Dhi Qar",
                          "Al Muthanna"],
    },
    "Egypt": {
        "Cairo": ["Cairo", "Giza", "Qalyubia", "Monufia",
                  "Gharbia", "Dakahlia", "Kafr el-Sheikh",
                  "Beheira", "Alexandria", "Damietta",
                  "Port Said", "Ismailia", "Suez", "Al Sharqia",
                  "Faiyum", "Beni Suef"],
        "Middle Egypt": ["Minya", "Asyut", "Sohag"],
        "Upper Egypt": ["Qena", "Luxor", "Aswan", "Red Sea"],
        "Western Desert": ["Matrouh", "New Valley"],
        "Sinai": ["North Sinai", "South Sinai"],
    },
    "Saudi Arabia": {
        "Hejaz": ["Makkah", "Al Madinah", "Tabuk"],
        "Nejd": ["Riyadh", "Al-Qassim", "Ha'il",
                 "Northern Borders", "Al-Jowf"],
        "Eastern Arabia": ["East"],
        "Asir": ["'Asir", "Al-Baha", "Jazan", "Najran"],
    },
    "Poland": {
        "Pomerania": ["Pomerania", "West Pomerania", "Lubusz"],
        "Greater Poland": ["Greater Poland",
                           "Kuyavia-Pomerania"],
        "East Prussia": ["Warmia-Masuria"],
        "Central Poland": ["Masovian Voivodeship", "Łódź"],
        "Eastern Poland": ["Podlaskie", "Lublin",
                           "Podkarpackie Voivodeship",
                           "Świętokrzyskie Voivodeship"],
        "Silesia": ["Silesia", "Opole", "Lower Silesia"],
        "Lesser Poland": ["Lesser Poland"],
    },
    "Ukraine": {
        "Western Ukraine": ["Lviv", "Volyn", "Rivne",
                            "Ternopil", "Ivano-Frankivsk",
                            "Zakarpattia", "Chernivtsi",
                            "Khmelnytskyi", "Vinnytsia"],
        "Central Ukraine": ["Kyiv", "Zhytomyr", "Cherkasy",
                            "Kirovohrad", "Poltava", "Chernihiv",
                            "Sumy"],
        "Eastern Ukraine": ["Kharkiv", "Donetsk", "Luhansk",
                            "Dnipropetrovsk", "Zaporizhzhia"],
        "Southern Ukraine": ["Odessa", "Mykolaiv", "Kherson"],
    },
    "Austria": {
        "Vienna": ["Vienna", "Lower Austria", "Burgenland"],
        "Southern Austria": ["Styria", "Carinthia"],
        "Upper Austria": ["Upper Austria", "Salzburg"],
        "Tyrol": ["Tyrol", "Vorarlberg"],
    },
    "Japan": {
        "Hokkaido": ["Hokkaido"],
        "Tohoku": ["Tohoku"],
        "Central Japan": ["Kanto", "Chubu"],
        "Western Japan": ["Kinki", "Chugoku", "Shikoku"],
        "Kyushu": ["Kyushu", "Nagasaki Prefecture",
                   "Saga Prefecture", "Okinawa"],
    },
    "Mexico": {
        "Northern Mexico": ["Baja California",
                            "Baja California Sur", "Sonora",
                            "Chihuahua", "Coahuila", "Nuevo León",
                            "Tamaulipas"],
        "Western Mexico": ["Sinaloa", "Nayarit", "Jalisco",
                           "Colima", "Michoacán"],
        "Central Mexico": ["Durango", "Zacatecas",
                           "Aguascalientes", "San Luis Potosí",
                           "Guanajuato", "Querétaro", "Hidalgo",
                           "Mexico", "State of Mexico",
                           "Morelos", "Puebla", "Tlaxcala",
                           "Veracruz"],
        "Southern Mexico": ["Guerrero", "Oaxaca", "Chiapas",
                            "Tabasco"],
        "Yucatán": ["Campeche", "Yucatán", "Quintana Roo"],
    },
    "Argentina": {
        "Northern Argentina": ["Salta", "Jujuy", "Formosa",
                               "Chaco", "Misiones", "Corrientes",
                               "Entre Ríos", "Tucumán",
                               "Santiago del Estero"],
        "Central Argentina": ["Córdoba", "Santa Fe", "La Rioja",
                              "Catamarca", "San Juan", "Mendoza",
                              "San Luis", "La Pampa"],
        "Buenos Aires": ["Buenos Aires"],
        "Patagonia": ["Neuquén", "Río Negro", "Chubut",
                      "Santa Cruz", "Tierra del Fuego"],
    },
    "Indonesia": {
        "Sumatra": ["Aceh", "North Sumatra", "West Sumatra",
                    "South Sumatra", "Riau", "Riau Islands",
                    "Jambi", "Bengkulu", "Lampung",
                    "Bangka Belitung Islands"],
        "Java": ["Jakarta", "Banten", "West Java",
                 "Central Java", "East Java", "Yogyakarta"],
        "Kalimantan": ["West Kalimantan", "Central Kalimantan",
                       "South Kalimantan", "East Kalimantan"],
        "Sulawesi": ["North Sulawesi", "Central Sulawesi",
                     "South Sulawesi", "Southeast Sulawesi",
                     "West Sulawesi", "Gorontalo"],
        "Lesser Sunda": ["Bali", "West Nusa Tenggara",
                         "East Nusa Tenggara"],
        "Maluku": ["Maluku", "North Maluku"],
        "Papua": ["Papua", "West Papua"],
    },
    "Pakistan": {
        "Punjab": ["Punjab", "Islamabad Capital Territory"],
        "Sindh": ["Sindh"],
        "Balochistan": ["Balochistan"],
        "Northern Pakistan": ["Khyber Pakhtunkhwa",
                              "Federally Administered Tribal Areas",
                              "Gilgit-Baltistan", "Azad Kashmir"],
    },
    "Kazakhstan": {
        "Western Kazakhstan": ["West Kazakhstan", "Atyrau",
                               "Mangystau", "Aktobe"],
        "Northern Kazakhstan": ["North Kazakhstan", "Kostanay",
                                "Pavlodar", "Akmola",
                                "Nur-Sultan"],
        "Central Kazakhstan": ["Karaganda"],
        "Southern Kazakhstan": ["Kyzylorda", "Turkistan",
                                "Jambyl", "Almaty"],
        "Eastern Kazakhstan": ["East Kazakhstan"],
    },
}

# Region containing the parent capital (for .expand <country>).
CAPITAL_REGION = {
    "Germany": "Brandenburg", "United States": "Southeast",
    "Russia": "Moscow Region", "China": "North China",
    "India": "North India", "Brazil": "Central Brazil",
    "Canada": "Ontario", "Australia": "New South Wales",
    "France": "Paris", "United Kingdom": "Southern England",
    "Spain": "Castile", "Italy": "Central Italy",
    "Turkey": "Central Anatolia", "Iran": "Tehran",
    "Iraq": "Central Iraq", "Egypt": "Cairo",
    "Saudi Arabia": "Nejd", "Poland": "Central Poland",
    "Ukraine": "Central Ukraine", "Austria": "Vienna",
    "Japan": "Central Japan", "Mexico": "Central Mexico",
    "Argentina": "Buenos Aires", "Indonesia": "Java",
    "Pakistan": "Punjab", "Kazakhstan": "Northern Kazakhstan",
}


def canon(parent, bare):
    return f"{bare} ({parent})"


def dissolve(rings):
    """Union outline of member rings via directed-edge cancel.

    Interior shared borders appear once in each direction and
    cancel; remaining directed edges stitch into closed rings.
    Returns dissolved rings, or None if stitching fails (caller
    falls back to the member rings)."""
    # Drop degenerate sliver rings (<3 distinct points): their
    # go-and-return edges cancel and break stitching.
    rings = [r for r in rings
             if len({tuple(p) for p in r}) >= 3]
    directed = Counter()
    for ring in rings:
        pts = [tuple(p) for p in ring]
        if len(pts) > 1 and pts[0] == pts[-1]:
            pts = pts[:-1]
        for a, b in zip(pts, pts[1:] + pts[:1]):
            if a != b:
                directed[(a, b)] += 1
    boundary = []
    for (a, b), n in directed.items():
        keep = n - directed.get((b, a), 0)
        boundary.extend([(a, b)] * max(0, keep))
    outgoing = defaultdict(list)
    for i, (a, b) in enumerate(boundary):
        outgoing[a].append(i)
    used = [False] * len(boundary)
    out_rings = []
    for start in range(len(boundary)):
        if used[start]:
            continue
        ring = []
        i = start
        while not used[i]:
            used[i] = True
            a, b = boundary[i]
            ring.append(a)
            if b == ring[0]:
                break
            cands = [j for j in outgoing.get(b, [])
                     if not used[j]]
            if not cands:
                return None
            if len(cands) == 1:
                i = cands[0]
            else:
                # Junction: keep the interior on the same side —
                # pick the outgoing edge next clockwise from the
                # reverse of the incoming direction (rings are
                # clockwise in lon/lat).
                back = math.atan2(a[1] - b[1], a[0] - b[0])
                def turn(j):
                    c = boundary[j][1]
                    ang = math.atan2(c[1] - b[1], c[0] - b[0])
                    return (back - ang) % (2 * math.pi)
                i = min(cands, key=turn)
        else:
            return None
        if len(ring) < 3:
            return None
        ring.append(ring[0])
        out_rings.append([[x, y] for x, y in ring])
    if not all(used):
        return None
    # Area must be preserved (signed; holes subtract).
    def signed(rs):
        total = 0.0
        for r in rs:
            pts = [tuple(p) for p in r]
            if pts and pts[0] != pts[-1]:
                pts = pts + [pts[0]]
            total += sum(x1 * y2 - x2 * y1
                         for (x1, y1), (x2, y2)
                         in zip(pts, pts[1:])) / 2
        return total
    if abs(signed(out_rings) - signed(rings)) > \
            max(1.0, abs(signed(rings)) * 0.02):
        return None
    return out_rings


def main():
    provinces = json.loads(
        (ROOT / "data/provinces.json").read_text())
    members_path = ROOT / "data/region_members.json"
    # Already generated? provinces.json then lists region names.
    sample = provinces.get("Germany", {}).get("states") or []
    if "Bavaria (Germany)" in sample and \
            "Berlin (Germany)" not in sample:
        print("already region-level; nothing to do "
              f"({sum(len(v['states']) for v in provinces.values())}"
              " regions)")
        return
    polygons = json.loads(
        (ROOT / "data/map_polygons.json").read_text())
    adjacency = json.loads(
        (ROOT / "data/province_adjacency.json").read_text())
    areas = json.loads((ROOT / "province_areas.json").read_text())

    old_to_region = {}
    regions_meta = {}
    new_provinces = {}
    for parent, groups in GROUPS.items():
        info = provinces[parent]
        old_states = info["states"]
        seen = []
        region_names = []
        for bare, members in groups.items():
            region = canon(parent, bare)
            region_names.append(region)
            member_full = [canon(parent, m) for m in members]
            regions_meta[region] = {"parent": parent,
                                    "members": member_full}
            for m in member_full:
                assert m not in old_to_region, f"dup {m}"
                old_to_region[m] = region
                seen.append(m)
        assert sorted(seen) == sorted(old_states), (
            parent, set(old_states) ^ set(seen))
        new_provinces[parent] = {
            "subregion": info["subregion"],
            "capital": canon(parent, CAPITAL_REGION[parent]),
            "states": region_names,
        }
    assert set(new_provinces) == set(provinces), \
        set(provinces) ^ set(new_provinces)

    def translate(name):
        return old_to_region.get(name, name)

    # --- polygons: dissolve member states per region ---------
    by_name = {e["name"]: e for e in polygons}
    new_polygons = []
    dissolved = fallback = 0
    emitted = set()
    for entry in polygons:
        name = entry["name"]
        region = old_to_region.get(name)
        if region is None:
            new_polygons.append(entry)
            continue
        if region in emitted:
            continue
        emitted.add(region)
        meta = regions_meta[region]
        rings = []
        for member in meta["members"]:
            rings.extend((by_name.get(member) or {})
                         .get("polygons") or [])
        merged = dissolve(rings) if rings else None
        if merged:
            dissolved += 1
        else:
            merged = rings
            fallback += 1
            print(f"  dissolve fallback: {region}")
        new_polygons.append({
            "name": region,
            "subregion": entry.get("subregion"),
            "parent": meta["parent"],
            "polygons": merged,
        })
    # Regions whose members had no polygon at all (none expected)
    for region, meta in regions_meta.items():
        if region not in emitted:
            print(f"  no polygon for {region}")

    # --- adjacency: union of member adjacency, translated ----
    member_adjacency = {}
    new_adjacency = {}
    all_names = set(adjacency) | set(old_to_region.values())
    for name in all_names:
        region = translate(name)
        bucket = new_adjacency.setdefault(region, set())
        for nb in adjacency.get(name) or []:
            if name in old_to_region:
                member_adjacency.setdefault(name, []).append(nb)
            target = translate(nb)
            if target != region:
                bucket.add(target)
    # Symmetrize.
    for a, nbs in list(new_adjacency.items()):
        for b in nbs:
            new_adjacency.setdefault(b, set()).add(a)
    new_adjacency = {k: sorted(v)
                     for k, v in sorted(new_adjacency.items())}

    # --- areas: region = sum of members -----------------------
    for region, meta in regions_meta.items():
        total = sum(areas.get(m, 0) or 0
                    for m in meta["members"])
        if total:
            areas[region] = total

    (ROOT / "data/provinces.json").write_text(
        json.dumps(new_provinces, ensure_ascii=False, indent=1))
    (ROOT / "data/map_polygons.json").write_text(
        json.dumps(new_polygons, ensure_ascii=False))
    (ROOT / "data/province_adjacency.json").write_text(
        json.dumps(new_adjacency, ensure_ascii=False))
    members_path.write_text(json.dumps({
        "version": 1,
        "regions": regions_meta,
        "old_to_region": old_to_region,
        "member_adjacency": member_adjacency,
    }, ensure_ascii=False, indent=1))
    (ROOT / "province_areas.json").write_text(
        json.dumps(areas, ensure_ascii=False))

    total_regions = sum(len(v["states"])
                        for v in new_provinces.values())
    print(f"regions: {total_regions} in {len(new_provinces)} "
          f"countries (was "
          f"{sum(len(v['states']) for v in provinces.values())} "
          f"states); dissolved {dissolved}, fallback {fallback}; "
          f"polygon entries {len(polygons)} -> "
          f"{len(new_polygons)}")


if __name__ == "__main__":
    main()

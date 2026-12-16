# Databricks notebook source
# MAGIC %md
# MAGIC # _wordlists: the earlier ProGraph-Search kit's name books, built from code
# MAGIC
# MAGIC 06 loads this with `%run ./_wordlists` and calls `build()`. It is the earlier kit's `kit/wordlists.py` (md5
# MAGIC a865088cd34ccd72b2a4c05cf8e99822) with two changes: `write()` keeps each list in `WL` instead of writing a Parquet
# MAGIC file, and Faker is imported when first needed. Seeded (`SEED`, and Faker per nation), so it gives the same lists every run, and so the same company names
# MAGIC the documents print. **Needs `faker==40.63.0`** (the version that made the lists; locale data changes between
# MAGIC Faker versions). Sizes used by the name views in 06: customer roots 400, supplier roots 300, descriptors 8,
# MAGIC supplier lines 12, suffixes 3, cities 10, first and last names 40.

# COMMAND ----------

import random, unicodedata

SEED = 20261125
WL = {}   # list name -> {column: values}, filled by build()

NATIONS = ["ALGERIA", "ARGENTINA", "BRAZIL", "CANADA", "EGYPT", "ETHIOPIA", "FRANCE", "GERMANY",
           "INDIA", "INDONESIA", "IRAN", "IRAQ", "JAPAN", "JORDAN", "KENYA", "MOROCCO", "MOZAMBIQUE",
           "PERU", "CHINA", "ROMANIA", "SAUDI ARABIA", "VIETNAM", "RUSSIA", "UNITED KINGDOM", "UNITED STATES"]

N_CITY, N_SUFFIX, N_NAME, N_CUST_ROOT, N_SUPP_ROOT, N_SEG_DESC, N_SUPP_DESC, N_NOUN = 10, 3, 40, 400, 300, 8, 12, 16

# Ten real cities per nation (commercial or industrial centres).
CITIES = {
 "ALGERIA": ["Algiers", "Oran", "Constantine", "Annaba", "Blida", "Batna", "Setif", "Sidi Bel Abbes", "Biskra", "Tlemcen"],
 "ARGENTINA": ["Buenos Aires", "Cordoba", "Rosario", "Mendoza", "La Plata", "San Miguel de Tucuman", "Mar del Plata", "Salta", "Santa Fe", "Bahia Blanca"],
 "BRAZIL": ["Sao Paulo", "Rio de Janeiro", "Belo Horizonte", "Curitiba", "Porto Alegre", "Campinas", "Joinville", "Santos", "Recife", "Manaus"],
 "CANADA": ["Toronto", "Montreal", "Vancouver", "Calgary", "Edmonton", "Ottawa", "Winnipeg", "Hamilton", "Windsor", "Halifax"],
 "EGYPT": ["Cairo", "Alexandria", "Giza", "Port Said", "Suez", "Mansoura", "Tanta", "Asyut", "Ismailia", "Damietta"],
 "ETHIOPIA": ["Addis Ababa", "Dire Dawa", "Mekelle", "Adama", "Gondar", "Hawassa", "Bahir Dar", "Jimma", "Dessie", "Harar"],
 "FRANCE": ["Paris", "Lyon", "Marseille", "Toulouse", "Lille", "Nantes", "Strasbourg", "Bordeaux", "Le Havre", "Grenoble"],
 "GERMANY": ["Hamburg", "Munich", "Stuttgart", "Frankfurt am Main", "Cologne", "Dusseldorf", "Bremen", "Hanover", "Nuremberg", "Leipzig"],
 "INDIA": ["Bombay", "Delhi", "Bangalore", "Madras", "Pune", "Ahmedabad", "Hyderabad", "Calcutta", "Coimbatore", "Ludhiana"],
 "INDONESIA": ["Jakarta", "Surabaya", "Bandung", "Medan", "Semarang", "Batam", "Makassar", "Palembang", "Tangerang", "Bekasi"],
 "IRAN": ["Tehran", "Isfahan", "Tabriz", "Mashhad", "Shiraz", "Ahvaz", "Karaj", "Qom", "Arak", "Bandar Abbas"],
 "IRAQ": ["Baghdad", "Basra", "Mosul", "Erbil", "Kirkuk", "Najaf", "Karbala", "Sulaymaniyah", "Nasiriyah", "Hillah"],
 "JAPAN": ["Tokyo", "Osaka", "Nagoya", "Yokohama", "Kobe", "Hamamatsu", "Kitakyushu", "Hiroshima", "Sendai", "Toyota"],
 "JORDAN": ["Amman", "Zarqa", "Irbid", "Aqaba", "Salt", "Madaba", "Mafraq", "Jerash", "Karak", "Sahab"],
 "KENYA": ["Nairobi", "Mombasa", "Kisumu", "Nakuru", "Eldoret", "Thika", "Machakos", "Nyeri", "Malindi", "Naivasha"],
 "MOROCCO": ["Casablanca", "Tangier", "Rabat", "Fes", "Marrakesh", "Agadir", "Kenitra", "Meknes", "Oujda", "Mohammedia"],
 "MOZAMBIQUE": ["Maputo", "Matola", "Beira", "Nampula", "Nacala", "Quelimane", "Tete", "Chimoio", "Pemba", "Xai-Xai"],
 "PERU": ["Lima", "Callao", "Arequipa", "Trujillo", "Chiclayo", "Piura", "Cusco", "Huancayo", "Iquitos", "Tacna"],
 "CHINA": ["Shanghai", "Shenzhen", "Guangzhou", "Tianjin", "Ningbo", "Suzhou", "Dongguan", "Qingdao", "Wuhan", "Chongqing"],
 "ROMANIA": ["Bucharest", "Cluj-Napoca", "Timisoara", "Iasi", "Constanta", "Brasov", "Craiova", "Ploiesti", "Pitesti", "Oradea"],
 "RUSSIA": ["Moscow", "Saint Petersburg", "Novosibirsk", "Yekaterinburg", "Nizhny Novgorod", "Kazan", "Samara", "Chelyabinsk", "Perm", "Togliatti"],
 "SAUDI ARABIA": ["Riyadh", "Jeddah", "Dammam", "Jubail", "Mecca", "Medina", "Khobar", "Yanbu", "Tabuk", "Buraydah"],
 "VIETNAM": ["Ho Chi Minh City", "Hanoi", "Haiphong", "Da Nang", "Bien Hoa", "Can Tho", "Thu Dau Mot", "Vung Tau", "Bac Ninh", "Nha Trang"],
 "UNITED KINGDOM": ["London", "Birmingham", "Manchester", "Leeds", "Glasgow", "Sheffield", "Bristol", "Coventry", "Liverpool", "Southampton"],
 "UNITED STATES": ["Chicago", "Houston", "Detroit", "Atlanta", "Cleveland", "Los Angeles", "Charlotte", "Milwaukee", "Columbus", "Dallas"],
}

# Main seaports, used by the event documents (a strike names a nation and a port).
PORTS = {"GERMANY": ["Hamburg", "Bremerhaven"], "FRANCE": ["Le Havre", "Marseille-Fos"],
         "UNITED KINGDOM": ["Felixstowe", "Southampton"], "UNITED STATES": ["Los Angeles", "Savannah"],
         "BRAZIL": ["Santos", "Paranagua"], "JAPAN": ["Yokohama", "Kobe"]}

# Company-form suffixes per nation (exactly N_SUFFIX each; a repeat weights the common form).
SUFFIX = {
 "ALGERIA": ["SARL", "SPA", "SARL"], "ARGENTINA": ["S.A.", "S.R.L.", "S.A."], "BRAZIL": ["Ltda.", "S.A.", "Ltda."],
 "CANADA": ["Inc.", "Ltd.", "Corp."], "EGYPT": ["S.A.E.", "Co.", "S.A.E."], "ETHIOPIA": ["PLC", "Share Co.", "PLC"],
 "FRANCE": ["S.A.", "SARL", "S.A."], "GERMANY": ["GmbH", "AG", "GmbH & Co. KG"], "INDIA": ["Pvt. Ltd.", "Ltd.", "Pvt. Ltd."],
 "INDONESIA": ["PT", "PT", "CV"], "IRAN": ["Co.", "PJS", "Co."], "IRAQ": ["Co.", "Co.", "Ltd."], "JAPAN": ["K.K.", "Co., Ltd.", "K.K."],
 "JORDAN": ["Co.", "PSC", "Co."], "KENYA": ["Ltd", "Ltd", "PLC"], "MOROCCO": ["SARL", "S.A.", "SARL"],
 "MOZAMBIQUE": ["Lda", "S.A.R.L.", "Lda"], "PERU": ["S.A.", "S.R.Ltda.", "S.A."], "CHINA": ["Co., Ltd.", "Co., Ltd.", "Group Co., Ltd."],
 "ROMANIA": ["S.R.L.", "S.A.", "S.R.L."], "RUSSIA": ["AOZT", "AO", "TOO"], "SAUDI ARABIA": ["Co.", "Co. Ltd.", "Est."],
 "VIETNAM": ["JSC", "Co., Ltd.", "JSC"], "UNITED KINGDOM": ["Ltd", "PLC", "Ltd"], "UNITED STATES": ["Inc.", "Corp.", "Inc."],
}

TLD_REAL = {"ALGERIA": ".dz", "ARGENTINA": ".com.ar", "BRAZIL": ".com.br", "CANADA": ".ca", "EGYPT": ".com.eg", "ETHIOPIA": ".com.et",
       "FRANCE": ".fr", "GERMANY": ".de", "INDIA": ".co.in", "INDONESIA": ".co.id", "IRAN": ".ir", "IRAQ": ".iq", "JAPAN": ".co.jp",
       "JORDAN": ".com.jo", "KENYA": ".co.ke", "MOROCCO": ".ma", "MOZAMBIQUE": ".co.mz", "PERU": ".com.pe", "CHINA": ".com.cn",
       "ROMANIA": ".ro", "RUSSIA": ".ru", "SAUDI ARABIA": ".com.sa", "VIETNAM": ".com.vn", "UNITED KINGDOM": ".co.uk", "UNITED STATES": ".com"}

# Every domain is under the reserved .example TLD (RFC 2606), keeping the nation's suffix as a label.
TLD = {k: v + ".example" for k, v in TLD_REAL.items()}

# Faker locale per nation; None uses a curated romanized list below.
LOCALE = {"ALGERIA": "fr_DZ", "ARGENTINA": "es_AR", "BRAZIL": "pt_BR", "CANADA": "en_CA", "FRANCE": "fr_FR", "GERMANY": "de_DE",
          "INDIA": "en_IN", "INDONESIA": "id_ID", "JAPAN": "ja_JP", "KENYA": "en_KE", "MOROCCO": "fr_DZ", "MOZAMBIQUE": "pt_PT",
          "PERU": "es_CO", "CHINA": "zh_CN", "ROMANIA": "ro_RO", "UNITED KINGDOM": "en_GB", "UNITED STATES": "en_US"}
_AR_F = ["Ahmed", "Mohamed", "Omar", "Youssef", "Khaled", "Hassan", "Mahmoud", "Mostafa", "Karim", "Tarek", "Nour", "Fatma", "Mona",
         "Rania", "Salma", "Dina", "Hoda", "Laila", "Amira", "Yasmin", "Samir", "Walid", "Hani", "Sherif", "Reem", "Huda"]
_AR_L = ["Hassan", "Mahmoud", "Ibrahim", "El-Sayed", "Abdel Rahman", "Farouk", "Mansour", "Nasser", "Saleh", "Fahmy", "Haddad",
         "Khalil", "Saad", "Younes", "Aziz", "Hamdan", "Qasim", "Darwish", "Sabry", "Othman", "Shaker", "Rashid", "Nabil", "Zaki"]
CURATED = {
 "EGYPT": (_AR_F, _AR_L), "IRAQ": (_AR_F, _AR_L + ["Al-Jubouri", "Al-Obaidi"]), "JORDAN": (_AR_F, _AR_L + ["Al-Majali", "Haddadin"]),
 "SAUDI ARABIA": (["Abdullah", "Faisal", "Saud", "Turki", "Fahad", "Nasser", "Khalid", "Majed", "Noura", "Sara", "Lama", "Hessa", "Reem", "Badr", "Yazeed", "Sultan"],
                  ["Al-Qahtani", "Al-Otaibi", "Al-Ghamdi", "Al-Zahrani", "Al-Harbi", "Al-Shehri", "Al-Dosari", "Al-Mutairi", "Al-Anazi", "Al-Subaie", "Al-Shammari", "Al-Malki"]),
 "IRAN": (["Ali", "Reza", "Mehdi", "Hossein", "Amir", "Saeed", "Behzad", "Kaveh", "Maryam", "Zahra", "Neda", "Shirin", "Parisa", "Leila", "Dariush", "Farhad"],
          ["Ahmadi", "Hosseini", "Karimi", "Rahimi", "Moradi", "Jafari", "Rezaei", "Mohammadi", "Sadeghi", "Kazemi", "Tehrani", "Shirazi", "Ghorbani", "Najafi"]),
 "ETHIOPIA": (["Abebe", "Tesfaye", "Kebede", "Mulugeta", "Dawit", "Yohannes", "Getachew", "Solomon", "Selam", "Tigist", "Meron", "Hiwot", "Mekdes", "Bethlehem", "Henok", "Samuel"],
              ["Bekele", "Alemu", "Haile", "Tadesse", "Girma", "Wolde", "Mengistu", "Desta", "Tekle", "Assefa", "Gebremedhin", "Negash", "Kassa", "Ayele"]),
 "RUSSIA": (["Aleksandr", "Dmitry", "Sergey", "Andrey", "Alexey", "Ivan", "Mikhail", "Nikolai", "Pavel", "Vladimir", "Yuri", "Oleg", "Igor", "Maxim", "Konstantin", "Viktor"],
            ["Ivanov", "Smirnov", "Kuznetsov", "Popov", "Volkov", "Sokolov", "Lebedev", "Kozlov", "Novikov", "Morozov", "Petrov", "Orlov", "Belov", "Zaitsev", "Pavlov", "Semenov"]),
 "VIETNAM": (["Anh", "Minh", "Huong", "Linh", "Tuan", "Hung", "Lan", "Thu", "Duc", "Hoa", "Quang", "Thanh", "Phuong", "Long", "Mai", "Nam"],
             ["Nguyen", "Tran", "Le", "Pham", "Hoang", "Vu", "Dang", "Bui", "Do", "Ngo", "Duong", "Ly", "Phan", "Vo"]),
}

# The distributor (the seller in every TPC-H order) and its clerk name pool.
DISTRIBUTOR = {"name": "Arvenholt Industrial Supply, Inc.", "short": "Arvenholt", "domain": "arvenholt.example",
               "hq": "2750 Corwin Industrial Parkway, Chicago, IL 60632, United States",
               "offices": {"GERMANY": "Arvenholt Industrial Supply GmbH, Ueberseeallee 12, 20457 Hamburg",
                           "FRANCE": "Arvenholt Industrial Supply SAS, 18 rue de la Republique, 69002 Lyon",
                           "UNITED KINGDOM": "Arvenholt Industrial Supply Ltd, 4 Trafford Wharf Road, Manchester M17 1AB",
                           "UNITED STATES": "Arvenholt Industrial Supply, Inc., 1450 West Fulton Market, Chicago, IL 60607",
                           "BRAZIL": "Arvenholt Suprimentos Industriais Ltda., Av. das Nacoes Unidas 12901, Sao Paulo - SP",
                           "JAPAN": "Arvenholt Industrial Supply K.K., 2-3-1 Nakanoshima, Kita-ku, Osaka"}}

SEGMENTS = {
 "AUTOMOBILE": [("Motorworks", "automotive aftermarket parts retail"), ("Auto Components", "vehicle component assembly"),
                ("Fleet Services", "commercial fleet maintenance"), ("Vehicle Systems", "special-purpose vehicle building"),
                ("Garage Supply", "independent garage supply"), ("Drivetrain", "drivetrain remanufacturing"),
                ("Coachworks", "bus and coach body building"), ("Auto Parts", "automotive parts wholesale")],
 "BUILDING": [("Construction", "general contracting"), ("Building Supply", "builders merchant"),
              ("Plumbing and Heating", "plumbing and heating installation"), ("Facades", "facade and cladding contracting"),
              ("Structures", "steel structure fabrication"), ("Interiors Fitout", "commercial interior fit-out"),
              ("Civil Works", "civil engineering"), ("Roofing", "roofing contracting")],
 "FURNITURE": [("Furniture", "office furniture manufacturing"), ("Interiors", "contract interiors"),
               ("Cabinetry", "kitchen and cabinet making"), ("Seating", "seating manufacturing"),
               ("Woodcraft", "solid wood furniture making"), ("Shopfitting", "shop and display fitting"),
               ("Home Furnishings", "furniture retail"), ("Upholstery", "upholstered furniture making")],
 "HOUSEHOLD": [("Home Goods", "household goods retail"), ("Housewares", "housewares wholesale"),
               ("Appliances", "small appliance assembly"), ("Hardware Stores", "hardware store chain"),
               ("Home Improvement", "home improvement retail"), ("Kitchenware", "kitchenware manufacturing"),
               ("Living", "home and garden retail"), ("Domestic Products", "domestic products distribution")],
 "MACHINERY": [("Machine Works", "industrial machinery manufacturing"), ("Engineering", "mechanical engineering services"),
               ("Hydraulics", "hydraulic systems"), ("Automation", "factory automation integration"),
               ("Pumps and Valves", "pump and valve manufacturing"), ("Industrial Services", "plant maintenance services"),
               ("Agricultural Machinery", "agricultural machinery dealing"), ("Tooling", "tool and die making")],
}

SUPPLIER_LINES = [("Metalworks", "brass, copper and steel fittings"), ("Castings", "precision die castings"),
                  ("Plating", "electroplating and surface finishing"), ("Fasteners", "fasteners and fixings"),
                  ("Components", "machined components"), ("Industrial Products", "general industrial components"),
                  ("Precision Parts", "CNC precision parts"), ("Tube and Pipe", "tube, pipe and couplings"),
                  ("Forge", "forged steel parts"), ("Finishing", "anodizing and polishing"),
                  ("Packaging and Parts", "kitted parts and packaging"), ("Alloys", "non-ferrous alloy parts")]

BRANDS = {}  # Brand#MN -> fictional brand name
_BRAND_NAMES = ["Ardenvik", "Brisseval", "Cassivel", "Dorvane", "Elvarth", "Fenmarrow", "Galvoray", "Hestrid", "Ilmarde",
                "Jorvessa", "Kaldrin", "Lurvane", "Marrovic", "Nethrin", "Orvessa", "Pellvane", "Quessaly", "Rastavel",
                "Selvarin", "Tarvessic", "Ulvarne", "Vestrin", "Wendrake", "Yarrovan", "Zelvorn"]
for i, (m, n) in enumerate([(m, n) for m in range(1, 6) for n in range(1, 6)]):
    BRANDS[f"Brand#{m}{n}"] = _BRAND_NAMES[i]
MAKERS = {"Manufacturer#1": "Halvenor Precision Works", "Manufacturer#2": "Kerrivane Industries",
          "Manufacturer#3": "Tamsery Castworks", "Manufacturer#4": "Pembrine Fabrication",
          "Manufacturer#5": "Quillemar Engineering"}
GRADE = {"STANDARD": "Standard", "SMALL": "Compact", "MEDIUM": "Mid-range", "LARGE": "Heavy-duty", "ECONOMY": "Economy", "PROMO": "Promo"}
CONTAINER_SIZE = {"SM": "small", "MED": "medium", "LG": "large", "JUMBO": "jumbo", "WRAP": "wrap"}
NOUNS = ["fitting", "coupling", "valve body", "bracket", "flange", "bushing", "elbow joint", "hinge", "connector",
         "mounting plate", "spacer", "pipe clamp", "end cap", "adapter", "manifold block", "sleeve"]

# Well-known real companies; generated names must not equal or contain these.
REAL_COMPANIES = """apple microsoft google alphabet amazon meta facebook tesla toyota honda nissan mazda subaru suzuki mitsubishi
hitachi toshiba panasonic sony sharp canon nikon fujitsu kyocera denso bosch siemens basf bayer daimler mercedes volkswagen audi bmw porsche
continental thyssenkrupp krupp henkel linde allianz lufthansa adidas puma sap merck schaeffler zf mahle knorr heraeus voith trumpf festo
renault peugeot citroen michelin airbus safran thales total totalenergies danone loreal schneider legrand alstom valeo faurecia saint-gobain
vinci bouygues orange carrefour auchan decathlon unilever shell bp rolls-royce jaguar dyson tesco sainsbury barclays hsbc vodafone bae
glaxo astrazeneca rio tinto anglo diageo burberry boeing ford general motors chrysler caterpillar deere john deere 3m honeywell ge
general electric whirlpool kohler stanley black decker grainger fastenal snap-on emerson parker hannifin eaton cummins dana timken
walmart target costco home depot lowes ikea ashley steelcase herman miller haworth knoll kimball hon samsung lg hyundai kia posco
tata reliance mahindra infosys wipro bajaj godrej larsen petrobras vale embraer gerdau weg natura itau bradesco ambev odebrecht
nestle philips abb ericsson volvo scania sandvik atlas copco skf electrolux husqvarna nokia kone wartsila maersk lego novartis roche
ubs zurich exxon chevron intel ibm oracle cisco hp dell lenovo huawei xiaomi alibaba tencent baidu haier midea gree byd geely sinopec
komatsu kubota yamaha kawasaki makita ryobi bridgestone yokohama sumitomo marubeni itochu mitsui nippon jfe ihi omron keyence fanuc smc
brembo pirelli fiat ferrari eni enel prysmian leonardo luxottica arcelor arcelormittal solvay ab inbev heineken akzo asml dsm randstad
colgate callaway fenwick brightline nordfix lumio strata halcyon delmonte crestway ashby bramwell cobalt kestrel ironleaf veloria
graymark marlow rennick torvik quellar orrin tessaline sabrecast kerrick holloway pemberton ostrava calloway northbridge
hilti wurth wuerth fischer norgren swagelok parker gates timken grundfos danfoss alfa laval watts victaulic mueller viega geberit
grohe hansgrohe legris camozzi aventics rexroth tsubaki nachi nsk ntn koyo jtekt thk misumi hitachi yaskawa nidec mabuchi
maersk hapag lloyd evergreen cosco msc cma cgm nedlloyd sealand yangming hanjin ups fedex dhl tnt emery airborne roadway yellow
conrail csx norfolk santa fe union pacific lloyds aig chubb allianz axa zurich generali tokio marine cigna travelers hartford
gazette journal wsj reuters
calex norton belmont marion lindberg morley kelley halberg fenton velan moran elsan solvex corix tovex noran morion solara
ferrex fenix calix elston aldgate marmora lorane isenberg callan kellan orlan melion prenova norgate vorex kavex garex""".split()


def _lev1(a, b):
    """True when a and b differ by at most one edit."""
    if abs(len(a) - len(b)) > 1:
        return False
    if len(a) == len(b):
        return sum(x != y for x, y in zip(a, b)) <= 1
    if len(a) > len(b):
        a, b = b, a
    return any(b[:i] + b[i + 1:] == a for i in range(len(b)))


def ascii_(s):
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()


def collides(name):
    """Equal to, containing, contained in, or one edit away from a well-known company or brand."""
    n = name.lower().replace(" ", "")
    return any(r == n or (len(r) >= 4 and r in n) or (len(n) >= 4 and n in r) or (len(r) >= 5 and _lev1(r, n))
               for r in REAL_COMPANIES)


def make_roots(count, rng, taken):
    a = ["Vel", "Tar", "Cor", "Bran", "Ost", "Kel", "Mar", "Dra", "Fen", "Hal", "Lun", "Quen", "Ser", "Tov", "Ulm", "Vor", "Wen",
         "Yar", "Zel", "Ald", "Bel", "Cal", "Dun", "Els", "Gar", "Hav", "Isen", "Jor", "Kav", "Lor", "Mel", "Nor", "Orl", "Pell",
         "Rav", "Sol", "Thal", "Ves", "Wyn", "Arn", "Brev", "Cren", "Dov", "Ferr", "Grav", "Hest", "Kern", "Lind", "Mor", "Pren"]
    b = ["mora", "vex", "indel", "holt", "ara", "eth", "ford", "wick", "lan", "stone", "bridge", "mark", "dale", "ric", "ova",
         "ex", "an", "ion", "esta", "ix", "orn", "ton", "via", "ent", "ane", "berg", "mont", "rock", "ley", "well", "gate", "ard"]
    out = []
    while len(out) < count:
        r = rng.choice(a) + rng.choice(b)
        if r in taken or collides(r) or len(r) < 5:
            continue
        taken.add(r); out.append(r)
    return out


def names_for(nation, rng):
    loc = LOCALE.get(nation)
    if loc is None:
        f, l = CURATED[nation]
        return [f[i % len(f)] for i in range(N_NAME)], [l[i % len(l)] for i in range(N_NAME)]
    from faker import Faker   # imported here, so loading this notebook does not need Faker
    fk = Faker(loc); fk.seed_instance(SEED + NATIONS.index(nation))
    roman = loc in ("ja_JP", "zh_CN")
    def uniq(fn):
        s, tries = [], 0
        while len(s) < N_NAME and tries < 5000:
            x = fn(); tries += 1
            if " " in x or x in s:  # single-word names keep "first last" two words
                continue
            s.append(x)
        while len(s) < N_NAME:
            s.append(s[len(s) % max(1, len(s))])
        return s
    if roman:
        return uniq(fk.first_romanized_name), uniq(fk.last_romanized_name)
    return uniq(fk.first_name), uniq(fk.last_name)


def write(name, cols):
    WL[name] = cols


def build():
    rng = random.Random(SEED)
    taken = set()
    cust_roots = make_roots(N_CUST_ROOT, rng, taken)
    supp_roots = make_roots(N_SUPP_ROOT, rng, taken)
    write("wl_customer_root", {"idx": list(range(N_CUST_ROOT)), "root": cust_roots})
    write("wl_supplier_root", {"idx": list(range(N_SUPP_ROOT)), "root": supp_roots})
    rows = [(k, i, c) for k, n in enumerate(NATIONS) for i, c in enumerate(CITIES[n])]
    assert all(len(CITIES[n]) == N_CITY for n in NATIONS)
    write("wl_nation_city", {"n_nationkey": [r[0] for r in rows], "idx": [r[1] for r in rows], "city": [r[2] for r in rows]})
    rows = [(k, i, s) for k, n in enumerate(NATIONS) for i, s in enumerate(SUFFIX[n])]
    write("wl_nation_suffix", {"n_nationkey": [r[0] for r in rows], "idx": [r[1] for r in rows], "suffix": [r[2] for r in rows]})
    write("wl_nation_tld", {"n_nationkey": list(range(25)), "tld": [TLD[n] for n in NATIONS]})
    fr, lr = [], []
    for k, n in enumerate(NATIONS):
        f, l = names_for(n, rng)
        fr += [(k, i, x, ascii_(x).lower().replace("'", "")) for i, x in enumerate(f)]
        lr += [(k, i, x, ascii_(x).lower().replace(" ", "").replace("'", "")) for i, x in enumerate(l)]
    for nm, rr in (("wl_first_name", fr), ("wl_last_name", lr)):
        write(nm, {"n_nationkey": [r[0] for r in rr], "idx": [r[1] for r in rr], "name": [r[2] for r in rr], "ascii": [r[3] for r in rr]})
    rows = [(s, i, d, ind) for s, lst in SEGMENTS.items() for i, (d, ind) in enumerate(lst)]
    write("wl_segment_descriptor", {"segment": [r[0] for r in rows], "idx": [r[1] for r in rows], "descriptor": [r[2] for r in rows], "industry": [r[3] for r in rows]})
    write("wl_supplier_line", {"idx": list(range(N_SUPP_DESC)), "descriptor": [d for d, _ in SUPPLIER_LINES], "specialty": [s for _, s in SUPPLIER_LINES]})
    write("wl_brand", {"p_brand": list(BRANDS), "brand_name": list(BRANDS.values())})
    write("wl_manufacturer", {"p_mfgr": list(MAKERS), "maker_name": list(MAKERS.values())})
    write("wl_type_grade", {"word": list(GRADE), "label": list(GRADE.values())})
    write("wl_container_size", {"word": list(CONTAINER_SIZE), "label": list(CONTAINER_SIZE.values())})
    write("wl_part_noun", {"idx": list(range(N_NOUN)), "noun": NOUNS})
    assert len(_BRAND_NAMES) == 25 and len(set(_BRAND_NAMES)) == 25
    for nm in list(BRANDS.values()) + list(MAKERS.values()):
        assert not collides(nm.split()[0]), nm
    return WL

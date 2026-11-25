# `generate_raw_data`: executed notebook with outputs

Job run `1108905972433264`, task run `905865076196432`, result **SUCCESS**, duration 21s. 
Source: `src/notebooks/01_generate_raw_data`. Exported from the run with `scripts/export_run_evidence.py`; outputs are verbatim apart from marked redactions.

# 01 · Generate raw operational data (synthetic)

**Northstar Moving & Storage** is a fictional national household-goods mover: 24 branches in 6 regions,
about 25k moves a year. Its source systems drop daily and monthly extracts into a landing zone:

| Source system | Landing path | Format |
|---|---|---|
| Booking CRM: booked moves and survey details | `raw/moves/` | JSON lines |
| Estimating tool: quotes | `raw/quotes/` | JSON lines |
| Dispatch / payroll / AP: job actuals after the move | `raw/job_actuals/` | CSV |
| Fuel card provider: weekly diesel index | `raw/fuel_index/` | CSV |
| HR / branch master data | `raw/branches/`, `raw/estimators/` | CSV |

**All data is synthetic.** It is generated here from a seeded model and has no link to any real company or customer.
The generator deliberately plants the business problem the build has to solve:

* Estimators price from a **rate card** using the *surveyed* weight. Virtual-video and phone surveys underestimate
  weight, and their share grows over time.
* The rate card **undercounts stairs and long carries** and assumes a **stale diesel price**. Diesel spikes in late 2026.
* Each estimator has a personal bias.
* A few raw records are bad on purpose (missing weight, zero prices, duplicate sends, impossible crew hours)
  so the pipeline's data-quality expectations have something to catch.

`mode=backfill` writes everything up to `as_of`. `mode=incremental` writes the next day's arrivals,
to show Auto Loader picking up only new files.

```python
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("landing_schema", "landing")
dbutils.widgets.dropdown("mode", "backfill", ["backfill", "incremental"])
dbutils.widgets.text("as_of", "2026-11-20")
dbutils.widgets.text("seed", "42")

CATALOG = dbutils.widgets.get("catalog")
LANDING = dbutils.widgets.get("landing_schema")
MODE = dbutils.widgets.get("mode")
AS_OF = dbutils.widgets.get("as_of")
SEED = int(dbutils.widgets.get("seed"))
assert CATALOG, "catalog parameter is required"
RAW = f"/Volumes/{CATALOG}/{LANDING}/raw"
print(f"mode={MODE} as_of={AS_OF} seed={SEED} -> {RAW}")
```

**Output:**

```text
mode=incremental as_of=2026-11-20 seed=42 -> /Volumes/relocation_demo/landing/raw
```

```python
import os, json
import numpy as np
import pandas as pd

rng = np.random.default_rng(SEED)
AS_OF_TS = pd.Timestamp(AS_OF)
START = pd.Timestamp("2024-01-01")
END = AS_OF_TS + pd.Timedelta(days=1)  # the universe includes one extra day for incremental mode
```

## Reference data: branches, estimators, fuel

```python
REGIONS = {
    "Northeast":     [("BOS", "Boston", "MA"), ("NYC", "New York Metro", "NJ"), ("PHL", "Philadelphia", "PA"), ("PIT", "Pittsburgh", "PA")],
    "Southeast":     [("ATL", "Atlanta", "GA"), ("CLT", "Charlotte", "NC"), ("ORL", "Orlando", "FL"), ("MIA", "Miami", "FL")],
    "Midwest":       [("CHI", "Chicago", "IL"), ("MSP", "Minneapolis", "MN"), ("CLE", "Cleveland", "OH"), ("STL", "St. Louis", "MO")],
    "South Central": [("DAL", "Dallas", "TX"), ("HOU", "Houston", "TX"), ("AUS", "Austin", "TX"), ("OKC", "Oklahoma City", "OK")],
    "Mountain":      [("DEN", "Denver", "CO"), ("PHX", "Phoenix", "AZ"), ("SLC", "Salt Lake City", "UT"), ("ABQ", "Albuquerque", "NM")],
    "West":          [("LAX", "Los Angeles", "CA"), ("SFO", "San Francisco Bay", "CA"), ("SEA", "Seattle", "WA"), ("PDX", "Portland", "OR")],
}
REGION_LABOR = {"Northeast": 54, "Southeast": 41, "Midwest": 44, "South Central": 40, "Mountain": 43, "West": 58}

rows = []
for region, metros in REGIONS.items():
    for code, metro, state in metros:
        rows.append(dict(
            branch_id=f"BR-{code}", branch_name=f"Northstar {metro}", region=region, metro=metro, state=state,
            labor_rate_hr=round(REGION_LABOR[region] * rng.uniform(0.95, 1.07), 2),
            crew_count=int(rng.integers(8, 26)), truck_count=int(rng.integers(5, 18)),
            demand_weight=float(rng.uniform(0.6, 1.5)),
        ))
branches = pd.DataFrame(rows)

est_rows = []
for b in branches.itertuples():
    for i in range(int(rng.integers(2, 5))):
        est_rows.append(dict(
            estimator_id=f"EST-{b.branch_id[3:]}-{i+1:02d}", branch_id=b.branch_id,
            hire_date=(START - pd.Timedelta(days=int(rng.integers(60, 3000)))).date().isoformat(),
            _bias=float(np.exp(rng.normal(0, 0.06))),  # hidden: personal estimating bias
        ))
estimators = pd.DataFrame(est_rows)

# Weekly diesel index: random walk around $3.90 with a late-2026 spike (a drift event the model must survive)
weeks = pd.date_range(START - pd.Timedelta(days=7), END + pd.Timedelta(days=60), freq="W-MON")
walk = np.cumsum(rng.normal(0, 0.035, len(weeks)))
diesel = 3.90 + walk - walk.mean() * 0.5
spike = np.clip((weeks - pd.Timestamp("2026-08-15")).days / 60.0, 0, 1) * 0.95
fuel = pd.DataFrame({"week_start": weeks.strftime("%Y-%m-%d"), "diesel_usd_gal": np.round(diesel + spike, 3)})
RATE_CARD_DIESEL = 3.95  # what the estimating tool assumes; never updated
```

## Booked moves (survey-time facts)

```python
days = pd.date_range(START, END, freq="D")
month = days.month.values
season = np.select([np.isin(month, [6, 7, 8]), np.isin(month, [5, 9]), np.isin(month, [12, 1, 2])], [1.75, 1.3, 0.65], 1.0)
weekday = np.where(days.dayofweek.values >= 5, 0.45, 1.12)
growth = 1 + 0.06 * (days - START).days.values / 365
daily_n = rng.poisson(68 * season * weekday * growth)
booked_day = np.repeat(days.values, daily_n)
N = len(booked_day)
print(f"generating {N:,} moves")

move_ids = np.array([f"MV-{i:07d}" for i in range(1, N + 1)])
br_p = branches.demand_weight.values / branches.demand_weight.sum()
branch_idx = rng.choice(len(branches), N, p=br_p)
branch_id = branches.branch_id.values[branch_idx]
region = branches.region.values[branch_idx]

segment = rng.choice(["private_residential", "corporate_relocation", "senior_living", "small_office"], N, p=[0.55, 0.30, 0.10, 0.05])
move_type = rng.choice(["local", "intrastate", "interstate"], N, p=[0.55, 0.15, 0.30])
move_type = np.where(segment == "corporate_relocation", rng.choice(["local", "intrastate", "interstate"], N, p=[0.25, 0.15, 0.60]), move_type)
distance = np.select(
    [move_type == "local", move_type == "intrastate"],
    [rng.uniform(4, 49, N), rng.uniform(50, 380, N)],
    np.clip(rng.lognormal(np.log(900), 0.55, N), 300, 2900),
).round(0)

home_size = np.where(segment == "small_office", "office",
              rng.choice(["studio", "1br", "2br", "3br", "4br_plus"], N, p=[0.08, 0.20, 0.30, 0.27, 0.15]))
home_size = np.where(segment == "senior_living", rng.choice(["studio", "1br", "2br"], N, p=[0.3, 0.5, 0.2]), home_size)
base_w = pd.Series(home_size).map({"studio": 2000, "1br": 3500, "2br": 6000, "3br": 9000, "4br_plus": 13000, "office": 8000}).values
true_weight = (base_w * rng.lognormal(0, 0.22, N)).round(-1)

# Survey mix shifts toward virtual over time -> accuracy erodes (the root cause of growing leakage)
t = (pd.to_datetime(booked_day) - START).days.values / (END - START).days
p_virtual = 0.28 + 0.27 * t
p_phone = 0.10 + 0.06 * t
u = rng.uniform(0, 1, N)
survey_type = np.where(u < p_virtual, "virtual_video", np.where(u < p_virtual + p_phone, "phone", "in_home"))
SURVEY_BIAS = {"in_home": (1.02, 0.05), "virtual_video": (1.13, 0.11), "phone": (1.22, 0.17)}
bias_mu = pd.Series(survey_type).map({k: v[0] for k, v in SURVEY_BIAS.items()}).values
bias_sd = pd.Series(survey_type).map({k: v[1] for k, v in SURVEY_BIAS.items()}).values
est_weight = (true_weight / (bias_mu * np.exp(rng.normal(0, bias_sd)))).round(-1)

service_level = rng.choice(["full_pack", "partial_pack", "load_only"], N, p=[0.35, 0.30, 0.35])
service_level = np.where(segment == "corporate_relocation", rng.choice(["full_pack", "partial_pack"], N, p=[0.8, 0.2]), service_level)
stairs = rng.choice([0, 1, 2, 3], N, p=[0.58, 0.22, 0.14, 0.06])
long_carry = rng.uniform(0, 1, N) < 0.18
elevator = rng.uniform(0, 1, N) < np.where(home_size == "office", 0.6, 0.12)
piano = rng.uniform(0, 1, N) < 0.04
safe = rng.uniform(0, 1, N) < 0.03
fine_art = rng.uniform(0, 1, N) < 0.05
storage_days = np.where(rng.uniform(0, 1, N) < 0.18, rng.integers(7, 91, N), 0)

lead_days = np.clip(rng.gamma(3.0, 8.0, N), 3, 90).astype(int)
booked_ts = pd.to_datetime(booked_day) + pd.to_timedelta(rng.integers(8 * 3600, 19 * 3600, N), unit="s")
move_date = (pd.to_datetime(booked_day) + pd.to_timedelta(lead_days, unit="D")).normalize()

# Assign an estimator from the move's branch
est_by_branch = estimators.groupby("branch_id").estimator_id.apply(list).to_dict()
estimator_id = np.array([est_by_branch[b][rng.integers(0, len(est_by_branch[b]))] for b in branch_id])

FIRST = ["James", "Maria", "Wei", "Aisha", "Robert", "Priya", "Carlos", "Emily", "Dmitri", "Grace", "Omar", "Hannah",
         "Luis", "Sofia", "Kenji", "Fatima", "Noah", "Olivia", "Mateo", "Chloe", "Samuel", "Leah", "Andre", "Nina"]
LAST = ["Smith", "Garcia", "Chen", "Johnson", "Patel", "Nguyen", "Kim", "Brown", "Lopez", "Okafor", "Miller", "Davis",
        "Rossi", "Haddad", "Novak", "Wilson", "Tanaka", "Moore", "Silva", "Clark"]
fn = rng.choice(FIRST, N); ln = rng.choice(LAST, N)
customer_name = np.char.add(np.char.add(fn, " "), ln)
customer_email = np.char.add(np.char.add(np.char.lower(fn), "."), np.char.add(np.char.lower(ln), np.char.add(rng.integers(10, 999, N).astype(str), "@example.com")))
customer_phone = np.array([f"(555) {a:03d}-{b:04d}" for a, b in zip(rng.integers(200, 999, N), rng.integers(0, 9999, N))])

DEST_STATES = ["AZ", "CA", "CO", "FL", "GA", "IL", "MA", "MN", "MO", "NC", "NJ", "NM", "NY", "OH", "OK", "OR", "PA", "TN", "TX", "UT", "VA", "WA"]
origin_state = branches.state.values[branch_idx]
dest_state = np.where(move_type == "interstate", rng.choice(DEST_STATES, N), origin_state)

moves = pd.DataFrame(dict(
    move_id=move_ids, booked_ts=booked_ts, requested_move_date=move_date.strftime("%Y-%m-%d"), origin_branch_id=branch_id,
    origin_state=origin_state, dest_state=dest_state, customer_name=customer_name, customer_email=customer_email,
    customer_phone=customer_phone, customer_segment=segment, move_type=move_type, distance_miles=distance,
    home_size=home_size, survey_type=survey_type, est_weight_lbs=est_weight, service_level=service_level,
    stairs_flights=stairs, long_carry=long_carry, elevator=elevator, piano=piano, safe=safe, fine_art=fine_art,
    storage_days=storage_days, estimator_id=estimator_id,
))
```

**Output:**

```text
generating 84,676 moves
```

## True cost to serve (hidden) and the estimator's rate-card quote

```python
def diesel_on(dates):
    idx = np.searchsorted(pd.to_datetime(fuel.week_start).values, pd.to_datetime(dates).values, side="right") - 1
    return fuel.diesel_usd_gal.values[np.clip(idx, 0, len(fuel) - 1)]

labor_rate = branches.labor_rate_hr.values[branch_idx]
svc_rate = pd.Series(service_level).map({"full_pack": 3.1, "partial_pack": 2.3, "load_only": 1.5}).values
specials = piano.astype(int) + safe.astype(int) + fine_art.astype(int)

def cost_components(weight, diesel_price, stairs_mult, long_carry_hrs, storage_rate=0.9):
    crew = np.where(weight < 4000, 2, np.where(weight < 9000, 3, 4))
    handling = weight / 1000 * svc_rate * (1 + stairs_mult * stairs) + long_carry * long_carry_hrs * weight / 1000 + specials * 2.5 + elevator * 1.2
    drive_hrs = np.where(move_type == "local", distance / 25, distance / 48 + 3)
    labor_hours = handling + drive_hrs * crew
    trucks = np.where(weight > 11000, 2, 1)
    truck_days = np.where(move_type == "local", 1, np.ceil(distance / 450) + 1) * trucks
    fuel_cost = distance * trucks * np.where(move_type == "interstate", 1.6, 2.0) / 6.5 * diesel_price
    packing = weight / 1000 * pd.Series(service_level).map({"full_pack": 92, "partial_pack": 44, "load_only": 9}).values
    accessorial = piano * 340 + safe * 260 + fine_art * 190 + storage_days * weight / 1000 * storage_rate
    return crew, labor_hours, truck_days, fuel_cost, packing, accessorial

# Truth: actual weight, actual diesel on the move date, full stairs/long-carry effort, claims risk
crew, labor_hours, truck_days, fuel_cost, packing, accessorial = cost_components(
    true_weight, diesel_on(move_date), stairs_mult=0.14, long_carry_hrs=0.35)
claim_p = 0.035 + np.where(survey_type == "virtual_video", 0.02, 0) + np.where(survey_type == "phone", 0.035, 0) + specials * 0.03 + stairs * 0.008
claims_cost = np.where(rng.uniform(0, 1, N) < claim_p, rng.lognormal(np.log(650), 0.8, N), 0)
labor_cost = labor_hours * labor_rate
actual_cost = (labor_cost + truck_days * 310 + fuel_cost + packing + accessorial + claims_cost) * rng.lognormal(0, 0.04, N)

# Rate card: surveyed weight, stale diesel, half the stairs effect, flat long-carry fee, personal estimator bias
_, rc_hours, rc_truck_days, rc_fuel, rc_pack, rc_acc = cost_components(
    est_weight, np.full(N, RATE_CARD_DIESEL), stairs_mult=0.07, long_carry_hrs=0.0)
rc_cost = rc_hours * labor_rate + rc_truck_days * 310 + rc_fuel + rc_pack + rc_acc + long_carry * 75 + 120  # 120 = claims reserve
est_bias = estimators.set_index("estimator_id")._bias.reindex(estimator_id).values
estimator_cost_estimate = (rc_cost * est_bias).round(2)

discount = np.select([segment == "corporate_relocation", segment == "senior_living"], [0.08, 0.03], rng.choice([0, 0, 0.03, 0.05], N))
quoted_price = (estimator_cost_estimate * 1.30 * (1 - discount)).round(2)
quote_type = np.where(rng.uniform(0, 1, N) < 0.7, "binding", "not_to_exceed")
quote_ts = booked_ts - pd.to_timedelta(rng.integers(3600, 6 * 86400, N), unit="s")

quotes = pd.DataFrame(dict(
    quote_id=np.char.replace(move_ids, "MV-", "Q-"), move_id=move_ids, quote_ts=quote_ts, estimator_id=estimator_id,
    quote_type=quote_type, estimator_cost_estimate=estimator_cost_estimate, discount_pct=discount, quoted_price=quoted_price,
))

completed_date = move_date + pd.to_timedelta(np.where(move_type == "interstate", np.ceil(distance / 450), 0), unit="D")
invoice_amount = np.where(quote_type == "binding", quoted_price, np.minimum(quoted_price, actual_cost * 1.30)).round(2)
actuals = pd.DataFrame(dict(
    move_id=move_ids, completed_date=completed_date.strftime("%Y-%m-%d"), actual_weight_lbs=true_weight, crew_size=crew,
    crew_hours=labor_hours.round(1), truck_days=truck_days, fuel_cost=fuel_cost.round(2), packing_materials_cost=packing.round(2),
    accessorial_cost=accessorial.round(2), claims_cost=claims_cost.round(2), labor_cost=labor_cost.round(2),
    actual_cost=actual_cost.round(2), invoice_amount=invoice_amount,
))
```

## Inject realistic data-quality defects

```python
def pick(frac):
    return rng.choice(N, int(N * frac), replace=False)

moves.loc[pick(0.004), "est_weight_lbs"] = np.nan                  # survey saved without a weight
moves.loc[pick(0.001), "est_weight_lbs"] = -1                      # sentinel from the CRM
moves.loc[pick(0.002), "distance_miles"] = 0                       # address not geocoded
quotes.loc[pick(0.002), "quoted_price"] = 0.0                      # draft quote exported by mistake
actuals.loc[pick(0.002), "crew_hours"] = 0.0                       # payroll not posted
actuals.loc[pick(0.001), "actual_cost"] = np.nan
dupes = moves.iloc[pick(0.003)].copy()                             # CRM re-sends the same booking
moves = pd.concat([moves, dupes], ignore_index=True)
print("defects injected; duplicate move sends:", len(dupes))
```

**Output:**

```text
defects injected; duplicate move sends: 254
```

## Land files in the volume

```python
for sub in ["moves", "quotes", "job_actuals", "fuel_index", "branches", "estimators"]:
    os.makedirs(f"{RAW}/{sub}", exist_ok=True)

def write_jsonl(df, path):
    df.to_json(path, orient="records", lines=True, date_format="iso")

written = []
if MODE == "backfill":
    branches.drop(columns=["demand_weight"]).to_csv(f"{RAW}/branches/branches.csv", index=False)
    estimators.drop(columns=["_bias"]).to_csv(f"{RAW}/estimators/estimators.csv", index=False)
    fuel[pd.to_datetime(fuel.week_start) <= AS_OF_TS].to_csv(f"{RAW}/fuel_index/fuel_index_history.csv", index=False)
    m = moves[moves.booked_ts.dt.normalize() <= AS_OF_TS]
    q = quotes[quotes.move_id.isin(m.move_id)]
    a = actuals[(pd.to_datetime(actuals.completed_date) <= AS_OF_TS) & actuals.move_id.isin(m.move_id)]
    for (y, mo), g in m.groupby([m.booked_ts.dt.year, m.booked_ts.dt.month]):
        write_jsonl(g, f"{RAW}/moves/moves_{y}_{mo:02d}.json"); written.append(("moves", f"{y}-{mo:02d}", len(g)))
    for (y, mo), g in q.groupby([q.quote_ts.dt.year, q.quote_ts.dt.month]):
        write_jsonl(g, f"{RAW}/quotes/quotes_{y}_{mo:02d}.json"); written.append(("quotes", f"{y}-{mo:02d}", len(g)))
    cd = pd.to_datetime(a.completed_date)
    for (y, mo), g in a.groupby([cd.dt.year, cd.dt.month]):
        g.to_csv(f"{RAW}/job_actuals/actuals_{y}_{mo:02d}.csv", index=False); written.append(("job_actuals", f"{y}-{mo:02d}", len(g)))
else:
    day = AS_OF_TS + pd.Timedelta(days=1)
    tag = day.strftime("%Y_%m_%d")
    m = moves[pd.to_datetime(moves.booked_ts).dt.normalize() == day]
    q = quotes[quotes.move_id.isin(m.move_id)]
    a = actuals[pd.to_datetime(actuals.completed_date) == day]
    write_jsonl(m, f"{RAW}/moves/moves_{tag}_daily.json"); written.append(("moves", tag, len(m)))
    write_jsonl(q, f"{RAW}/quotes/quotes_{tag}_daily.json"); written.append(("quotes", tag, len(q)))
    a.to_csv(f"{RAW}/job_actuals/actuals_{tag}_daily.csv", index=False); written.append(("job_actuals", tag, len(a)))
    fw = fuel[(pd.to_datetime(fuel.week_start) > AS_OF_TS) & (pd.to_datetime(fuel.week_start) <= day)]
    if len(fw):
        fw.to_csv(f"{RAW}/fuel_index/fuel_index_{tag}.csv", index=False); written.append(("fuel_index", tag, len(fw)))

summary = pd.DataFrame(written, columns=["entity", "batch", "rows"]).groupby("entity").agg(files=("batch", "count"), rows=("rows", "sum"))
print(summary.to_string())
```

**Output:**

```text
files  rows
entity                  
job_actuals      1    48
moves            1    33
quotes           1    33
```

## Ground-truth profile of the planted problem
Printed here so a reader can later check that the pipeline and the model recover it.

```python
done = actuals.completed_date.astype("datetime64[ns]") <= AS_OF_TS
gt = pd.DataFrame({"survey_type": survey_type, "est": estimator_cost_estimate, "act": actual_cost, "done": done})
gt = gt[gt.done]
gt["overrun_pct"] = (gt.act - gt.est) / gt.est
print(gt.groupby("survey_type").overrun_pct.describe()[["count", "mean", "50%"]].round(3).to_string())
print(f"\nmean |estimate error| = ${np.abs(gt.act - gt.est).mean():,.0f} on {len(gt):,} completed moves")
```

**Output:**

```text
count   mean    50%
survey_type                         
in_home        37051.0  0.008 -0.006
phone          10935.0  0.132  0.080
virtual_video  34816.0  0.075  0.041

mean |estimate error| = $421 on 82,802 completed moves
```

```python
dbutils.notebook.exit(json.dumps({"mode": MODE, "files_written": int(summary.files.sum()), "rows": summary.rows.to_dict()}))
```

**Notebook exit value:**

```json
{"mode": "incremental", "files_written": 3, "rows": {"job_actuals": 48, "moves": 33, "quotes": 33}}
```

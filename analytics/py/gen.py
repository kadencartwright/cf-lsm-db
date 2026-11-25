"""Synthetic PostHog-style events, shared by the engine ingest (via NDJSON) and bulk tables.

100 teams with Zipf-like sizes; users per team proportional; 30 days; event mix
with a signup funnel. Deterministic per seed.
"""
import numpy as np

EVENTS = np.array(["$pageview", "$pageleave", "$autocapture", "button_clicked", "search", "signup_started", "signup_completed", "purchase", "feature_used", "$identify"])
EVENT_P = np.array([0.40, 0.15, 0.20, 0.08, 0.06, 0.03, 0.02, 0.01, 0.04, 0.01])
BROWSERS = np.array(["Chrome", "Safari", "Firefox", "Edge", "Mobile Safari", "Chrome iOS"])
OSES = np.array(["Windows", "Mac OS X", "iOS", "Android", "Linux"])
COUNTRIES = np.array(["US", "GB", "DE", "FR", "IN", "BR", "CA", "AU", "JP", "NL"])
PATHS = np.array(["/", "/pricing", "/docs", "/blog", "/signup", "/app", "/app/settings", "/app/insights", "/checkout", "/about"])
TEAMS = 100
DAY_US = 86_400_000_000
START_US = 1_790_000_000_000_000  # fixed epoch for reproducibility (2026-09)
DAYS = 30


def team_weights():
    w = 1.0 / np.arange(1, TEAMS + 1) ** 1.1
    return w / w.sum()


def batch(rng: np.random.Generator, n: int, seq_base: int = 0, shard: int = 0):
    team = rng.choice(TEAMS, size=n, p=team_weights()).astype(np.int32) + 1
    users_per_team = (200_000 * team_weights())[team - 1].astype(np.int64) + 50
    user = (rng.random(n) * users_per_team).astype(np.int64)
    ts = START_US + (rng.random(n) * DAYS * DAY_US).astype(np.int64)
    ev = EVENTS[rng.choice(len(EVENTS), size=n, p=EVENT_P)]
    return {
        "uuid": [f"{seq_base:012x}-{i:08x}" for i in range(n)],
        "team_id": team,
        "event": ev,
        "distinct_id": np.char.add("u", user.astype(str)),
        "timestamp_us": ts,
        "session_id": np.char.add("s", (user * 31 + ts // 1_800_000_000).astype(str)),
        "browser": BROWSERS[rng.integers(0, len(BROWSERS), n)],
        "os": OSES[rng.integers(0, len(OSES), n)],
        "country": COUNTRIES[rng.integers(0, len(COUNTRIES), n)],
        "current_url": np.char.add("https://app.example.com", PATHS[rng.integers(0, len(PATHS), n)]),
        "properties_size": rng.integers(80, 320, n),
    }

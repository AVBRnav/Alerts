#!/usr/bin/env python3
"""
Universal Live Cricket Watcher: Favorite Odds Spikes + High-Scoring Ground Run-Line Drops
=========================================================================================
Follows EVERY live cricket match in progress across all leagues (IPL, BBL, SA20,
ILT20, PSL, CPL, T20Is, ODIs) and sends instant Telegram alerts for:
  1. Favorite Moneyline (h2h) Odds Spikes (e.g., 1.12 -> 1.75)
  2. 20-Over (T20) & 50-Over (ODI) Run-Line Drops ONLY on high-scoring grounds
     (e.g., 188.5 -> 170.5 at Chinnaswamy/Wankhede/Sharjah/Centurion/Gabba)

Pure alerts only (no stakes/bankroll output). Control everything from Telegram on iPad:
  /status               Show live settings, active leagues & match count
  /set fav 1.35         Favorite threshold for Moneyline spike alerts
  /set jump 0.35        Minimum decimal odds jump for Moneyline alerts
  /set prob 15          Minimum win-probability drop (%) for Moneyline alerts
  /set t20drop 15       Minimum run-line drop (runs) for 20-over T20 alerts
  /set odidrop 25       Minimum run-line drop (runs) for 50-over ODI alerts
  /set cooldown 2       Minutes before the same alert key can fire again
  /grounds              List tracked high-scoring batting grounds
  /addground <name>     Add a custom high-scoring ground from your iPad
  /pause | /resume      Pause or resume all alerts
  /test                 Send sample Moneyline spike + 20-over & 50-over run-line alerts

Environment Variables (.env or Railway/Render Variables):
  ODDS_API_KEY=...             (Required — https://the-odds-api.com/)
  TELEGRAM_BOT_TOKEN=...       (Required — from @BotFather)
  TELEGRAM_CHAT_ID=...         (Required — your numeric Telegram chat ID)
  CRICKETDATA_API_KEY=...      (Recommended — live score + exact venue matching)
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Deque, Dict, List, Optional, Tuple

try:
    import requests
except ImportError:
    requests = None

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


# --- Credentials ---
ODDS_API_KEY = os.getenv("ODDS_API_KEY", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
CRICKETDATA_API_KEY = os.getenv("CRICKETDATA_API_KEY", "").strip()

REGIONS = os.getenv("ODDS_REGIONS", "us,uk,eu,au")
ODDS_API_BASE = "https://api.the-odds-api.com/v4"
CRICKETDATA_URL = "https://api.cricapi.com/v1/currentMatches"
SETTINGS_FILE = Path(os.getenv("SETTINGS_FILE", "settings.json"))


# Curated high-scoring batting grounds across major T20 & ODI leagues
DEFAULT_HIGH_SCORING_GROUNDS: List[str] = [
    # IPL / India
    "chinnaswamy",       # Bengaluru
    "wankhede",          # Mumbai
    "rajiv gandhi",      # Hyderabad (Uppal)
    "eden gardens",      # Kolkata
    "arun jaitley",      # Delhi
    "narendra modi",     # Ahmedabad
    "holkar",            # Indore
    "brabourne",         # Mumbai
    "dy patil",          # Navi Mumbai
    "dharamshala",       # HPCA Stadium
    # BBL / Australia
    "gabba",             # Brisbane
    "marvel stadium",    # Melbourne (Docklands)
    "docklands",         # Melbourne
    "adelaide oval",     # Adelaide
    "bellerive",         # Hobart
    "blundstone",        # Hobart
    "sydney cricket ground",
    # SA20 / South Africa
    "wanderers",         # Johannesburg
    "centurion",         # SuperSport Park
    "supersport park",   # Centurion
    "newlands",          # Cape Town
    "st george",         # Gqeberha
    # ILT20 / UAE
    "sharjah",           # Sharjah Cricket Stadium
    "dubai international",
    # PSL / Pakistan
    "rawalpindi",        # Pindi Cricket Stadium
    "gaddafi",           # Lahore
    "multan",            # Multan Cricket Stadium
    "national stadium",  # Karachi
    # CPL / West Indies
    "kensington oval",   # Barbados
    "warner park",       # St Kitts
    "darren sammy",      # St Lucia
    # England / New Zealand (T20 & ODI batting paradises)
    "trent bridge",      # Nottingham
    "edgbaston",         # Birmingham
    "kennington oval",   # The Oval, London
    "headingley",        # Leeds
    "eden park",         # Auckland
    "seddon park",       # Hamilton
    "bay oval",          # Mount Maunganui
]


@dataclass
class Settings:
    fav_max_odds: float = float(os.getenv("FAV_MAX_START_ODDS", "1.35"))
    spike_min_jump: float = float(os.getenv("SPIKE_MIN_JUMP", "0.35"))
    min_prob_drop_pct: float = float(os.getenv("MIN_PROB_DROP_PCT", "15.0"))
    t20_min_run_drop: float = float(os.getenv("T20_MIN_RUN_DROP", "15.0"))
    odi_min_run_drop: float = float(os.getenv("ODI_MIN_RUN_DROP", "25.0"))
    poll_seconds: int = int(os.getenv("POLL_SECONDS", "15"))
    rolling_window_sec: int = int(os.getenv("ROLLING_WINDOW_SEC", "300"))  # 5-min lookback
    cooldown_minutes: int = int(os.getenv("COOLDOWN_MINUTES", "2"))
    high_scoring_only: bool = True
    paused: bool = False
    grounds: List[str] = field(default_factory=lambda: list(DEFAULT_HIGH_SCORING_GROUNDS))


@dataclass
class PricePoint:
    timestamp: float
    value: float
    bookmaker: str


settings_lock = threading.Lock()
active_leagues: List[Tuple[str, str]] = []
live_match_count: int = 0
score_cache_ts: float = 0.0
score_cache_data: List[dict] = []


def load_settings() -> Settings:
    s = Settings()
    if SETTINGS_FILE.exists():
        try:
            data = json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
            for k, v in data.items():
                if hasattr(s, k):
                    setattr(s, k, v)
        except Exception as exc:
            print(f"[WARN] Could not read {SETTINGS_FILE}: {exc}")
    return s


def save_settings(s: Settings) -> None:
    try:
        SETTINGS_FILE.write_text(json.dumps(asdict(s), indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save {SETTINGS_FILE}: {exc}")


def implied_prob_pct(decimal_odds: float) -> float:
    return 100.0 if decimal_odds <= 1.0 else (1.0 / decimal_odds) * 100.0


def is_match_live(commence_time_iso: str, now_ts: float) -> bool:
    if not commence_time_iso:
        return True
    try:
        dt = datetime.fromisoformat(commence_time_iso.replace("Z", "+00:00"))
        return dt.timestamp() <= now_ts
    except Exception:
        return True


def detect_format(sport_key: str, sport_title: str, total_line: Optional[float] = None) -> str:
    """Classify match format as 'ODI' (50-over), 'T20' (20-over), or 'OTHER'."""
    blob = f"{sport_key} {sport_title}".lower()
    if any(tag in blob for tag in ("odi", "one_day", "50", "world_cup")):
        return "ODI"
    if any(tag in blob for tag in ("t20", "ipl", "bbl", "big_bash", "ilt20", "sa20", "psl", "cpl", "blast", "mlc")):
        return "T20"
    if total_line is not None:
        if total_line >= 235:
            return "ODI"
        if 115 <= total_line <= 230:
            return "T20"
    return "OTHER"


def is_high_scoring_venue(venue: str, grounds: List[str]) -> bool:
    if not venue:
        return False
    v_low = venue.lower()
    return any(g.lower() in v_low for g in grounds)


def refresh_live_match_context() -> List[dict]:
    """Fetch live scores & venues from CricketData.org (cached 30s to save quota)."""
    global score_cache_ts, score_cache_data
    if not CRICKETDATA_API_KEY or requests is None:
        return []
    now = time.time()
    if now - score_cache_ts < 30:
        return score_cache_data
    try:
        resp = requests.get(
            CRICKETDATA_URL,
            params={"apikey": CRICKETDATA_API_KEY, "offset": 0},
            timeout=8,
        )
        if resp.ok:
            score_cache_data = resp.json().get("data", [])
            score_cache_ts = now
    except Exception:
        pass
    return score_cache_data


def lookup_match_venue_and_score(home: str, away: str) -> Tuple[str, Optional[str]]:
    """Return (venue_name, score_line) for a live match if available."""
    matches = refresh_live_match_context()
    h_low, a_low = home.lower(), away.lower()
    for m in matches:
        teams_blob = " ".join(m.get("teams", [])).lower() + " " + m.get("name", "").lower()
        if h_low in teams_blob or a_low in teams_blob:
            venue = m.get("venue", "") or ""
            score_parts = [
                f"{sc.get('inning', '')}: {sc.get('r')}/{sc.get('w')} ({sc.get('o')} ov)"
                for sc in m.get("score", [])
            ]
            return venue, (" | ".join(score_parts) if score_parts else None)
    return "", None


def format_odds_alert(
    league: str,
    match_name: str,
    team: str,
    old_odds: float,
    new_odds: float,
    bookmaker: str,
    venue: str = "",
    score_line: Optional[str] = None,
) -> str:
    old_p = implied_prob_pct(old_odds)
    new_p = implied_prob_pct(new_odds)
    now_str = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    lines = [
        f"🚨 *LIVE FAVORITE ODDS JUMP* ({now_str})",
        f"*League:* {league}",
        f"*Match:* {match_name}",
        f"*Favorite:* {team}",
        f"*Odds:* `{old_odds:.2f}` → `{new_odds:.2f}` (+{new_odds - old_odds:.2f})",
        f"*Win Prob:* {old_p:.1f}% → {new_p:.1f}% (-{old_p - new_p:.1f} pts)",
        f"*Source:* {bookmaker}",
    ]
    if venue:
        lines.append(f"*Ground:* {venue}")
    if score_line:
        lines.append(f"*Live Score:* {score_line}")
    return "\n".join(lines)


def format_runline_alert(
    fmt: str,
    league: str,
    match_name: str,
    peak_line: float,
    curr_line: float,
    bookmaker: str,
    venue: str,
    score_line: Optional[str] = None,
) -> str:
    now_str = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    overs_label = "20-OVER" if fmt == "T20" else "50-OVER"
    drop = peak_line - curr_line

    lines = [
        f"📉 *{overs_label} RUN LINE REDUCED (HIGH-SCORING GROUND)* ({now_str})",
        f"*League:* {league}",
        f"*Match:* {match_name}",
        f"*Ground:* {venue or 'High-Scoring Venue'}",
        f"*Run Line:* `{peak_line:.1f}` → `{curr_line:.1f}` (-{drop:.1f} runs)",
        f"*Source:* {bookmaker}",
    ]
    if score_line:
        lines.append(f"*Live Score:* {score_line}")
    return "\n".join(lines)


def send_telegram(message: str) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("[LOCAL PREVIEW — set TELEGRAM_BOT_TOKEN & TELEGRAM_CHAT_ID to push to iPad]\n")
        print(message)
        print()
        return False
    if requests is None:
        raise RuntimeError("Install requests: pip install requests")

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    resp = requests.post(
        url,
        json={"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "Markdown"},
        timeout=10,
    )
    if not resp.ok:
        print(f"[ERROR] Telegram API {resp.status_code}: {resp.text}")
        return False
    return True


def handle_command(text: str, s: Settings) -> str:
    parts = text.strip().split()
    if not parts:
        return ""
    cmd = parts[0].lower()

    with settings_lock:
        if cmd == "/status":
            state = "⏸ PAUSED" if s.paused else "🟢 LIVE"
            leagues_str = ", ".join(t for _, t in active_leagues) if active_leagues else "None active"
            venue_note = "Connected (CricketData)" if CRICKETDATA_API_KEY else "⚠️ Set CRICKETDATA_API_KEY for auto venue check"
            return (
                f"📡 *Live Cricket Watcher — {state}*\n"
                f"• Favorite odds spike: `<= {s.fav_max_odds:.2f}` & `+{s.spike_min_jump:.2f}` (`-{s.min_prob_drop_pct:.0f}%` prob)\n"
                f"• 20-Over run-line drop: `-{s.t20_min_run_drop:.0f}` runs (high-scoring grounds)\n"
                f"• 50-Over run-line drop: `-{s.odi_min_run_drop:.0f}` runs (high-scoring grounds)\n"
                f"• Repeat buffer: `{s.cooldown_minutes} min`\n"
                f"• Venue feed: {venue_note}\n"
                f"• Live matches tracked: `{live_match_count}` | Leagues: {leagues_str}"
            )
        if cmd == "/pause":
            s.paused = True
            save_settings(s)
            return "⏸ Alerts paused. Text `/resume` to turn back on."
        if cmd == "/resume":
            s.paused = False
            save_settings(s)
            return "🟢 Alerts resumed for all live cricket matches."
        if cmd == "/grounds":
            return "🏟 *High-Scoring Grounds Tracked:*\n" + ", ".join(s.grounds)
        if cmd == "/addground" and len(parts) >= 2:
            new_g = " ".join(parts[1:]).strip().lower()
            if new_g not in s.grounds:
                s.grounds.append(new_g)
                save_settings(s)
            return f"✅ Added `{new_g}` to high-scoring grounds ({len(s.grounds)} total)."
        if cmd == "/test":
            a1 = format_odds_alert(
                league="ILT20 (Test)",
                match_name="MI Emirates vs. Desert Vipers",
                team="MI Emirates",
                old_odds=1.12,
                new_odds=1.75,
                bookmaker="Live Feed",
                venue="Sharjah Cricket Stadium",
                score_line="MI Emirates: 52/2 (6.1 ov)",
            )
            a2 = format_runline_alert(
                fmt="T20",
                league="IPL (Test)",
                match_name="RCB vs. MI",
                peak_line=194.5,
                curr_line=176.5,
                bookmaker="Live Feed",
                venue="M. Chinnaswamy Stadium, Bengaluru",
                score_line="RCB: 41/2 (5.2 ov)",
            )
            a3 = format_runline_alert(
                fmt="ODI",
                league="ODI Series (Test)",
                match_name="England vs. Australia",
                peak_line=328.5,
                curr_line=299.5,
                bookmaker="Live Feed",
                venue="Trent Bridge, Nottingham",
                score_line="ENG: 94/3 (18.4 ov)",
            )
            return f"{a1}\n\n{a2}\n\n{a3}"
        if cmd == "/set" and len(parts) == 3:
            key = parts[1].lower()
            try:
                val = float(parts[2])
            except ValueError:
                return "❌ Value must be a number (e.g., `/set t20drop 15`)."

            if key == "fav":
                s.fav_max_odds = val
            elif key == "jump":
                s.spike_min_jump = val
            elif key == "prob":
                s.min_prob_drop_pct = val
            elif key == "t20drop":
                s.t20_min_run_drop = val
            elif key == "odidrop":
                s.odi_min_run_drop = val
            elif key == "cooldown":
                s.cooldown_minutes = max(1, int(val))
            else:
                return "❌ Use: `fav`, `jump`, `prob`, `t20drop`, `odidrop`, or `cooldown`."

            save_settings(s)
            return f"✅ Updated `{key}` to `{val}`. Text `/status` to confirm."

    return (
        "Commands:\n"
        "`/status` • `/test` • `/grounds` • `/addground <name>` • `/pause` • `/resume`\n"
        "`/set fav 1.35` • `/set jump 0.35` • `/set t20drop 15` • `/set odidrop 25` • `/set cooldown 2`"
    )


def telegram_command_listener(s: Settings) -> None:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID or requests is None:
        return
    offset = 0
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    while True:
        try:
            resp = requests.get(url, params={"timeout": 25, "offset": offset}, timeout=30)
            if resp.ok:
                for update in resp.json().get("result", []):
                    offset = update["update_id"] + 1
                    msg = update.get("message", {})
                    chat_id = str(msg.get("chat", {}).get("id", ""))
                    text = msg.get("text", "")
                    if chat_id != TELEGRAM_CHAT_ID or not text.startswith("/"):
                        continue
                    reply = handle_command(text, s)
                    if reply:
                        send_telegram(reply)
        except Exception as exc:
            print(f"[WARN] Telegram listener error: {exc}")
            time.sleep(5)


def discover_cricket_sports() -> List[Tuple[str, str]]:
    resp = requests.get(f"{ODDS_API_BASE}/sports/", params={"apiKey": ODDS_API_KEY}, timeout=15)
    resp.raise_for_status()
    return [
        (sp["key"], sp["title"])
        for sp in resp.json()
        if sp.get("active") and str(sp.get("key", "")).startswith("cricket")
    ]


def fetch_markets(sport_key: str) -> List[dict]:
    """Fetch both Moneyline (h2h) and Run Line (totals) in one API call."""
    resp = requests.get(
        f"{ODDS_API_BASE}/sports/{sport_key}/odds/",
        params={
            "apiKey": ODDS_API_KEY,
            "regions": REGIONS,
            "markets": "h2h,totals",
            "oddsFormat": "decimal",
        },
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()


def extract_h2h_and_totals(event: dict) -> Tuple[Dict[str, Tuple[float, str]], Optional[Tuple[float, str]]]:
    """Return (best_h2h_per_team, latest_innings_total_line)."""
    best_h2h: Dict[str, Tuple[float, str]] = {}
    totals_candidates: List[Tuple[float, str]] = []

    for book in event.get("bookmakers", []):
        book_name = book.get("title", book.get("key", "Unknown"))
        for market in book.get("markets", []):
            mkey = market.get("key")
            if mkey == "h2h":
                for out in market.get("outcomes", []):
                    team, price = out.get("name"), out.get("price")
                    if team and isinstance(price, (int, float)):
                        if team not in best_h2h or price > best_h2h[team][0]:
                            best_h2h[team] = (float(price), book_name)
            elif mkey == "totals":
                for out in market.get("outcomes", []):
                    pt = out.get("point")
                    if isinstance(pt, (int, float)) and pt >= 100:
                        totals_candidates.append((float(pt), book_name))
                        break

    # Use median total line across books if multiple are returned
    total_line = None
    if totals_candidates:
        totals_candidates.sort(key=lambda x: x[0])
        total_line = totals_candidates[len(totals_candidates) // 2]
    return best_h2h, total_line


def run_live_loop(s: Settings) -> None:
    global active_leagues, live_match_count
    if requests is None:
        sys.exit("Missing dependency. Run: pip install requests python-dotenv")
    if not ODDS_API_KEY:
        sys.exit("Missing ODDS_API_KEY (set it in .env or Railway/Render Variables).")

    threading.Thread(target=telegram_command_listener, args=(s,), daemon=True).start()

    odds_history: Dict[Tuple[str, str], Deque[PricePoint]] = {}
    runline_peak: Dict[str, float] = {}
    cooldown_until: Dict[str, float] = {}
    last_discovery = 0.0

    send_telegram("🟢 *Live Cricket Watcher started.* Tracking favorite spikes + high-scoring 20/50-over run-line drops.")

    while True:
        now = time.time()
        if now - last_discovery > 600:
            try:
                active_leagues = discover_cricket_sports()
                last_discovery = now
            except Exception as exc:
                print(f"[WARN] League discovery error: {exc}")

        with settings_lock:
            snap = Settings(**asdict(s))

        if snap.paused:
            time.sleep(snap.poll_seconds)
            continue

        current_live = 0
        for sport_key, sport_title in active_leagues:
            try:
                events = fetch_markets(sport_key)
            except Exception as exc:
                print(f"[WARN] Fetch failed for {sport_key}: {exc}")
                continue

            for ev in events:
                if not is_match_live(ev.get("commence_time", ""), now):
                    continue

                current_live += 1
                event_id = ev.get("id", "")
                home = ev.get("home_team", "Home")
                away = ev.get("away_team", "Away")
                match_name = f"{home} vs. {away}"
                venue, score_line = lookup_match_venue_and_score(home, away)

                team_prices, total_info = extract_h2h_and_totals(ev)

                # 1) Favorite Moneyline Odds-Jump Check (all live matches)
                for team, (curr_odds, book_name) in team_prices.items():
                    hkey = (event_id, team)
                    cd_key = f"h2h:{event_id}:{team}"
                    dq = odds_history.setdefault(hkey, deque())
                    dq.append(PricePoint(timestamp=now, value=curr_odds, bookmaker=book_name))

                    while dq and (now - dq[0].timestamp) > snap.rolling_window_sec:
                        dq.popleft()

                    if len(dq) < 2 or now < cooldown_until.get(cd_key, 0):
                        continue

                    min_recent = min(p.value for p in dq)
                    jump = curr_odds - min_recent
                    prob_drop = implied_prob_pct(min_recent) - implied_prob_pct(curr_odds)

                    if (
                        min_recent <= snap.fav_max_odds
                        and jump >= snap.spike_min_jump
                        and prob_drop >= snap.min_prob_drop_pct
                    ):
                        send_telegram(
                            format_odds_alert(
                                league=sport_title,
                                match_name=match_name,
                                team=team,
                                old_odds=min_recent,
                                new_odds=curr_odds,
                                bookmaker=book_name,
                                venue=venue,
                                score_line=score_line,
                            )
                        )
                        dq.clear()
                        dq.append(PricePoint(timestamp=now, value=curr_odds, bookmaker=book_name))
                        cooldown_until[cd_key] = now + (snap.cooldown_minutes * 60)

                # 2) 20-Over / 50-Over Run-Line Drop Check (HIGH-SCORING GROUNDS ONLY)
                if total_info is not None:
                    curr_line, book_name = total_info
                    fmt = detect_format(sport_key, sport_title, curr_line)
                    if fmt in ("T20", "ODI"):
                        ground_ok = (not snap.high_scoring_only) or (not CRICKETDATA_API_KEY) or is_high_scoring_venue(venue, snap.grounds)
                        if ground_ok:
                            prev_peak = runline_peak.get(event_id, curr_line)
                            if curr_line > prev_peak:
                                runline_peak[event_id] = curr_line
                                prev_peak = curr_line

                            min_drop = snap.t20_min_run_drop if fmt == "T20" else snap.odi_min_run_drop
                            cd_key = f"tot:{event_id}"

                            if (prev_peak - curr_line) >= min_drop and now >= cooldown_until.get(cd_key, 0):
                                send_telegram(
                                    format_runline_alert(
                                        fmt=fmt,
                                        league=sport_title,
                                        match_name=match_name,
                                        peak_line=prev_peak,
                                        curr_line=curr_line,
                                        bookmaker=book_name,
                                        venue=venue,
                                        score_line=score_line,
                                    )
                                )
                                # Reset peak to current reduced line so further drops alert again
                                runline_peak[event_id] = curr_line
                                cooldown_until[cd_key] = now + (snap.cooldown_minutes * 60)

        live_match_count = current_live
        time.sleep(snap.poll_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description="Universal Live Cricket Watcher")
    parser.add_argument("--dry-run", action="store_true", help="Preview all alert types locally")
    args = parser.parse_args()

    s = load_settings()
    if args.dry_run:
        send_telegram(handle_command("/test", s))
    else:
        run_live_loop(s)


if __name__ == "__main__":
    main()

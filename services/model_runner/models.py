"""Basketball models served by the Model Runner. Pure Python, so they can be unit-tested.

wp   live win probability from the game state (Stern's random-walk model)
sim  Monte Carlo of the possessions left, giving a distribution of final margins
elo  pre-game matchup from Elo ratings (FiveThirtyEight NBA conventions)
"""
from __future__ import annotations

import math
import random

GAME_SECONDS = 48 * 60
SIGMA_48 = 13.0          # SD of an NBA final margin about its expectation (~12-13.5 pts)
POSSESSION_VALUE = 1.1   # expected points of having the ball
HOME_COURT_ELO = 70      # NBA home court in Elo points (538 used ~70-100)
ELO_PER_POINT = 28.0     # 538: 28 Elo points ~ 1 point of spread


def _phi(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def _num(inputs: dict, key: str, default=None, lo=None, hi=None) -> float:
    if key not in inputs:
        if default is None:
            raise ValueError(f"missing input '{key}'")
        return float(default)
    try:
        v = float(inputs[key])
    except (TypeError, ValueError):
        raise ValueError(f"input '{key}' must be a number")
    if (lo is not None and v < lo) or (hi is not None and v > hi):
        raise ValueError(f"input '{key}'={v} out of range [{lo}, {hi}]")
    return v


def win_probability(inputs: dict) -> dict:
    """Home win probability. Inputs: margin (home minus away), seconds_left,
    spread (pre-game expected home margin, default 0), possession (+1 home, -1 away, 0)."""
    margin = _num(inputs, "margin", lo=-80, hi=80)
    secs = _num(inputs, "seconds_left", lo=0, hi=GAME_SECONDS)
    spread = _num(inputs, "spread", 0, -30, 30)
    poss = _num(inputs, "possession", 0, -1, 1)
    t = secs / GAME_SECONDS                      # fraction of the game left
    mu = margin + spread * t + POSSESSION_VALUE * poss
    if t == 0:
        p = 1.0 if margin > 0 else 0.0 if margin < 0 else 0.5
    else:
        p = _phi(mu / (SIGMA_48 * math.sqrt(t)))
    return {"home_win_prob": round(p, 4), "expected_final_margin": round(mu, 2),
            "uncertainty_pts": round(SIGMA_48 * math.sqrt(t), 2)}


def simulate(inputs: dict) -> dict:
    """Monte Carlo the rest of the game possession by possession.
    Inputs: margin, seconds_left, home_ortg/away_ortg (points per 100 possessions,
    default 115), pace (possessions per 48 min per team, default 99), n (default 5000), seed."""
    margin = _num(inputs, "margin", lo=-80, hi=80)
    secs = _num(inputs, "seconds_left", lo=0, hi=GAME_SECONDS)
    h_ortg = _num(inputs, "home_ortg", 115, 80, 150)
    a_ortg = _num(inputs, "away_ortg", 115, 80, 150)
    pace = _num(inputs, "pace", 99, 80, 120)
    n = int(_num(inputs, "n", 5000, 100, 50000))
    rng = random.Random(int(_num(inputs, "seed", 0)))
    poss = round(pace * secs / GAME_SECONDS)      # possessions per team left

    def pts(ortg: float) -> int:
        # shot mix: 3PA share ~40%, FT trips ~12%; scale make rates to hit the ORtg
        ppp = ortg / 100.0
        u = rng.random()
        if u < 0.12:                              # free-throw trip (two at ~78%)
            return (rng.random() < .78) + (rng.random() < .78)
        if u < 0.12 + 0.35:                       # three
            return 3 if rng.random() < min(.95, ppp * .33) else 0
        return 2 if rng.random() < min(.95, ppp * .48) else 0

    finals, ot = [], 0
    for _ in range(n):
        m = margin
        for _ in range(poss):
            m += pts(h_ortg) - pts(a_ortg)
        if m == 0:
            ot += 1
            m = 0.5 if rng.random() < 0.5 else -0.5  # coin-flip overtime
        finals.append(m)
    finals.sort()
    q = lambda p: finals[min(len(finals) - 1, int(p * len(finals)))]
    return {"home_win_prob": round(sum(f > 0 for f in finals) / n, 4),
            "overtime_prob": round(ot / n, 4), "possessions_left": poss,
            "margin_p10": q(.10), "margin_p50": q(.50), "margin_p90": q(.90), "sims": n}


def elo(inputs: dict) -> dict:
    """Pre-game: home_elo, away_elo, neutral (1 for the NBA Cup final in Indianapolis)."""
    h = _num(inputs, "home_elo", lo=1000, hi=2000)
    a = _num(inputs, "away_elo", lo=1000, hi=2000)
    neutral = _num(inputs, "neutral", 0, 0, 1)
    dr = h - a + (0 if neutral else HOME_COURT_ELO)
    p = 1.0 / (1.0 + 10 ** (-dr / 400.0))
    return {"home_win_prob": round(p, 4), "elo_diff": round(dr, 1),
            "implied_spread": round(dr / ELO_PER_POINT, 1)}


MODELS = {"wp": win_probability, "sim": simulate, "elo": elo}


def run(model_fullname: str, inputs: dict) -> dict:
    key = model_fullname.split("/")[-1].split(":")[0]   # "hoops/wp:1.0" -> "wp"
    if key not in MODELS:
        raise KeyError(f"unknown model '{model_fullname}'")
    return MODELS[key](inputs)

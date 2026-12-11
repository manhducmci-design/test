# main.py — VERSION 9.1.R1 (iqair) — full features merge
# ==============================================================================
# v8.5 = v8.6 + toàn bộ v8.7 features đã fix trong quá trình review:
#   [PERF v8.6]
#   1. check_connect cache 5 phút
#   2. Fetch M1/M5/M15 song song + cache M5/M15 theo khung
#   3. Balance updater adaptive: idle 60s / active 20s
#   4. Poll pending result trong countdown: 5s/lần
#   5. Timing log: fetch_candles / check_connect / execute_trade / zones / pa_scan
#
#   [LOGIC v8.7]
#   6. STRONG_TRUE_REVERSAL_PATTERNS — loại continuation patterns khỏi override
#      logic (fix bug 3Soldiers vừa continuation vừa reversal)
#   7. ENABLE_REGIME_RANGE_SANITY — downgrade STRONG_TREND_* xuống RANGING_WIDE
#      khi range 20 nến M5 quá hẹp so với ATR (catch case "trend label sai")
#   8. ZONE-BIAS-OVERRIDE — cho phép counter-zone-bias khi có M1 retest/
#      false_breakout xác nhận cùng hướng signal (giải deadlock zone vs trend)
#   9. Countdown dashboard — hiển thị countdown_message/deadline trên dashboard
#  10. Log khởi động bổ sung: Regime range sanity
# ==============================================================================


# ============ 1. IMPORTS & ENVIRONMENT SETUP ============
import asyncio
import atexit
import time
import sys
import socket
import logging
import os
import threading
import uuid
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import json
import math
import webbrowser
from datetime import datetime, timedelta, timezone
from trade_tracker import TradeTracker
from learning_loop import load_learning_report
from strategies.main_helpers import (
    normalize_tick, candles_to_df, candles_to_dicts, resample_m1_to_m5,
    safe_volume_confirmed, map_pa_result_int,
    SignalDeduper, BoxStateManager,
)
from strategies.detectors import DETECTORS as BACKTEST_DETECTORS  # tuỳ chọn

if getattr(sys, "frozen", False) or "__compiled__" in globals():
    os.chdir(os.path.dirname(os.path.abspath(sys.argv[0])))

from zone_manager import ZoneManager
from config import (
    ASSET, CANDLE_TIME, CANDLE_NUMBER, EXPIRY_TIME,
    EMAIL, PASSWORD, LICENSE_EMAIL, ACCOUNT_TYPE, STRATEGY_369, ENABLE_FAKEY,
    SKIP_M5_LAST_MINUTE, LEVEL_TOLERANCE, DERIV_API_TOKEN,
)

try:
    from config import ZONE_TOLERANCE_MINOR, ZONE_TOLERANCE_MAJOR
except ImportError:
    ZONE_TOLERANCE_MINOR = 0.0002
    ZONE_TOLERANCE_MAJOR = 0.0005

SKIP_M5_FIRST_MINUTE = True # tắt mở skip nến đầu tiên M0 của nến M5

try:
    from config import ADX_THRESHOLD
except ImportError:
    ADX_THRESHOLD = 18

try:
    from core.price_validator import PriceValidator
    from config import TWELVEDATA_API_KEY, VALIDATE_CANDLE, CANDLE_TOLERANCE_PIPS
    _HAS_PV = True
except ImportError:
    _HAS_PV = False
    VALIDATE_CANDLE = False
    TWELVEDATA_API_KEY = ""
    CANDLE_TOLERANCE_PIPS = 2.0

from core.connection import connect_iq, is_asset_available
from core.data_fetcher import get_candles, get_candles_raw
from core.network_utils import call_with_timeout, set_heartbeat_fn
from core.trade_debug import log_trade_debug
from core.asset_guard import is_otc_asset
from core.news_calendar import get_news_calendar_guard
from strategies.trendline_engine import analyze_dynamic_trendlines
# === BROKER FRAMEWORK (opt-in, zero-impact khi tắt) ===
try:
    from brokers.factory import (
        USE_BROKER_FRAMEWORK,
        create_broker,
        connect_broker as _connect_broker,
        get_broker_name,
        get_broker_display_name,
    )
    _HAS_BROKER_FRAMEWORK = True
except ImportError as _bf_err:
    _HAS_BROKER_FRAMEWORK = False
    USE_BROKER_FRAMEWORK = False
    def get_broker_name(): return "iq"
    def get_broker_display_name(name=None): return "IQ Option"
    logging.warning(f"brokers framework unavailable: {_bf_err}")



# ══════════════════════════════════════════════════════════════════════
# [P0 FIX v9.2] SAFE GLOBAL INIT — chèn tự động
# Fix: _flow_tracker, _knowledge_brain, meta_labeler undefined errors
# Idempotent: chạy patch nhiều lần không gây trùng lặp
# ══════════════════════════════════════════════════════════════════════

# --- Optional imports (fail-safe) ---
try:
    from strategies.flow_tracker import FlowTracker as _FlowTrackerClass
    _HAS_FLOW_TRACKER = True
except ImportError:
    _FlowTrackerClass = None
    _HAS_FLOW_TRACKER = False

try:
    from strategies.flow_router import FlowRouter as _FlowRouterClass
    _HAS_FLOW_ROUTER = True
except ImportError:
    _FlowRouterClass = None
    _HAS_FLOW_ROUTER = False

try:
    from trading.knowledge_brain import KnowledgeBrain as _KBClass
    _HAS_KB_CLASS = True
except ImportError:
    _KBClass = None
    _HAS_KB_CLASS = False

# --- NullObject sentinels (tránh AttributeError khi module thiếu) ---
class _NullFlowTracker:
    def track(self, *a, **k): return None
    def check_expired(self, *a, **k): return 0
    def pending_count(self, *a, **k): return 0
    def get_pending_summary(self, *a, **k): return {"total": 0, "by_pattern": {}}

class _NullFlowRouter:
    def get_mode(self, *a, **k): return "SHADOW"
    def is_live(self, *a, **k): return False
    def record_result(self, *a, **k): return None
    def register_discovery(self, *a, **k): return None

# --- Global placeholders ---
_flow_tracker = None
_flow_router = None
_knowledge_brain = None
meta_labeler = None
_meta_brain = None
_ai_meta_labeler = None

# [CLEANUP] PA_CORRELATION_GROUPS defined once in Section 2

# --- ENABLE sync ---
if not _HAS_KB_CLASS:
    ENABLE_KNOWLEDGE_BRAIN = False

# --- Lazy accessors (NullObject fallback) ---
def _get_flow_tracker():
    global _flow_tracker
    if _flow_tracker is not None:
        return _flow_tracker
    if not _HAS_FLOW_TRACKER:
        _flow_tracker = _NullFlowTracker()
        return _flow_tracker
    try:
        _flow_tracker = _FlowTrackerClass()
    except Exception:
        _flow_tracker = _NullFlowTracker()
    return _flow_tracker

def _get_flow_router():
    global _flow_router
    if _flow_router is not None:
        return _flow_router
    if not _HAS_FLOW_ROUTER:
        _flow_router = _NullFlowRouter()
        return _flow_router
    try:
        _flow_router = _FlowRouterClass()
    except Exception:
        _flow_router = _NullFlowRouter()
    return _flow_router

# ══════════════════════════════════════════════════════════════════════
# --- Eager init (fix _flow_tracker always None bug) ---
try:
    _flow_tracker = _get_flow_tracker()
    _flow_router = _get_flow_router()
except Exception:
    pass

# --- v3: Weekend fetch skip config ---
IS_WEEKEND_SKIP_FETCH = True   # Skip fetch when market UNKNOWN + weekend
WEEKEND_FETCH_INTERVAL_SEC = 300  # Chỉ fetch lại mỗi 5 phút khi weekend
_weekend_last_fetch_ts = [0.0]  # mutable để update trong scan


# ══════════════════════════════════════════════════════════════════════
# [v5 FIX] FLOW AUTO-TRADE CONFIG
# ══════════════════════════════════════════════════════════════════════
FLOW_AUTO_TRADE_ENABLED = True   # v8: disabled, wait for SETUP backtest pass

# ══════════════════════════════════════════════════════════════════
# [v18] FLOW WEIGHTED VOTING — Candle 0.85 + Flow 0.15
# ══════════════════════════════════════════════════════════════════
FLOW_VOTING_ENABLED = True       # Bật flow vote
FLOW_VOTING_DRY_RUN = False       # True = chỉ log, không đổi stake/skip (verify trước khi bật False)
FLOW_VOTE_WEIGHT = 0.15          # Flow weight (Candle = 0.85)
FLOW_MIN_STRENGTH = 0.40         # Flow signal cần >= ngưỡng để vote
FLOW_OPPOSE_STAKE_MULT = 0.5     # Giảm stake 50% khi flow oppose mạnh
FLOW_OPPOSE_SKIP_THRESHOLD = 0.15 # Nếu candle_score - flow_weight < threshold → skip

FLOW_DISCOVERY_ENABLED = True     # v12: flow shadow (research)
FLOW_ALLOW_ASIA_OB = True        # v14.3: allow ASIA OB detection (set True to enable)
FLOW_ASIA_MIN_STRENGTH = 0.60      # v14.5: ASIA OB strength >= 0.60 (filter fakes)
FLOW_ASIA_MIN_ATR = 0.55           # v14.5: ASIA OB min ATR
DISCOVERY_ENABLED = True   # v17: no edge
FLOW_AUTO_TRADE_MIN_STRENGTH = 0.70          # Min strength to auto-trade
FLOW_STAKE = 3.00
FLOW_EXPIRY = 1                   # minutes

# END [P0 FIX v9.2]

# ══════════════════════════════════════════════════════════════════════
# [v5 FIX] FLOW CYCLE — discover + track + LIVE + optional trade
# ══════════════════════════════════════════════════════════════════════
def _v5_flow_cycle(df, current_price, session, regime, asset):
    """Discover flow patterns, track shadow, return signal dict or None.

    v14.3: Added diagnostic logging, early tracking, config-driven session/atr.
    """
    try:
        from strategies.flow_based import discover_all, check_flow_entry
    except ImportError as _v5e:
        log_msg(f'      🌊 [FLOW] import failed: {_v5e}', 'warning')
        return None
    if _flow_tracker is None or _flow_router is None:
        log_msg(
            f'      🌊 [FLOW] SKIP: tracker/router unavailable '
            f'(tracker_ok={_flow_tracker is not None}, router_ok={_flow_router is not None})',
            'trade',
        )
        return None
    if df is None or len(df) < 20:
        return None

    # Build candle dicts (last 500)
    _candles = []
    try:
        for _, row in df.tail(500).iterrows():
            try:
                _candles.append({
                    'time': row.get('time', 0),
                    'open': float(row['open']),
                    'high': float(row['high']),
                    'low': float(row['low']),
                    'close': float(row['close']),
                })
            except (KeyError, TypeError, ValueError):
                continue
    except Exception:
        return None
    if len(_candles) < 20:
        return None

    # ATR pips
    _atr_pips = 0.9
    try:
        _h = [c['high'] for c in _candles[-15:]]
        _l = [c['low'] for c in _candles[-15:]]
        _c = [c['close'] for c in _candles[-15:]]
        _trs = []
        for i in range(1, len(_h)):
            _trs.append(max(_h[i]-_l[i], abs(_h[i]-_c[i-1]), abs(_l[i]-_c[i-1])))
        if _trs:
            _atr_pips = (sum(_trs)/len(_trs)) * 10000
    except Exception:
        pass

    # v14.3 Fix A: log entry state
    log_msg(
        f'      🌊 [FLOW-ENTRY] session={session} regime={regime} '
        f'atr={_atr_pips:.2f}p candles={len(_candles)}',
        'trade',
    )

    # Discover
    try:
        _patterns = discover_all(_candles, lookback_ob=200, lookback_fvg=200, lookback_liq=400)
    except Exception as _v5de:
        log_msg(f'      🌊 [FLOW] discover_all error: {type(_v5de).__name__}: {_v5de}', 'warning')
        return None
    if not _patterns:
        log_msg('      🌊 [FLOW] 0 patterns discovered → skip', 'trade')
        return None

    # v14.3 Fix A: log pattern count
    log_msg(f'      🌊 [FLOW] {len(_patterns)} patterns discovered', 'trade')

    # v14.3 Fix B: track raw patterns for shadow learning (before entry filter)
    # v14.5: ASIA strength guard — filter fake OB
    if session == 'ASIA':
        _v5_asia_min_str = float(globals().get('FLOW_ASIA_MIN_STRENGTH', 0.60))
        _v5_patterns_filtered = []
        for _v5_pf in _patterns:
            _pf_str = float(getattr(_v5_pf, 'strength', 0.0) or 0.0)
            if _pf_str >= _v5_asia_min_str:
                _v5_patterns_filtered.append(_v5_pf)
        if len(_v5_patterns_filtered) < len(_patterns):
            log_msg(
                f'      🌊 [FLOW-ASIA-FILTER] {len(_patterns)} -> {len(_v5_patterns_filtered)} '
                f'patterns (strength >= {_v5_asia_min_str:.2f})',
                'trade',
            )
        _patterns = _v5_patterns_filtered
        if not _patterns:
            log_msg(
                f'      🌊 [FLOW-ASIA-REJECT] no patterns pass strength >= {_v5_asia_min_str:.2f}',
                'trade',
            )
            return None

    _v5_raw_tracked = 0
    _v5_raw_failed = 0
    _v5_raw_tracked_ids = set()  # [FIX v18.x] Chống track trùng
    try:
        for _v5_p in _patterns:
            _v5_pid = getattr(_v5_p, 'pattern_id', None)
            _v5_pdir = getattr(_v5_p, 'direction', None)
            _v5_pstr = getattr(_v5_p, 'strength', 0.5)
            if not _v5_pid or _v5_pdir not in ('call', 'put'):
                continue
            try:
                _v5_raw_sig = {
                    'pattern_id': str(_v5_pid),
                    'direction': _v5_pdir,
                    'strength': float(_v5_pstr),
                    'is_live': False,
                    'entry_price': current_price,
                    'expiry_sec': 120,
                    '_raw_discovered': True,
                }
                _flow_tracker.track(
                    _v5_raw_sig,
                    current_price=current_price,
                    session=session,
                    regime=regime,
                    expiry_sec=120,
                )
                _v5_raw_tracked_ids.add(str(_v5_pid))  # [FIX] Đánh dấu đã track
                _v5_raw_tracked += 1
            except Exception:
                _v5_raw_failed += 1
                continue
        if _v5_raw_tracked > 0:
            log_msg(
                f'      🌊 [FLOW-RAW-TRACK] {_v5_raw_tracked} raw patterns tracked '
                f'(failed={_v5_raw_failed}) for shadow learning',
                'trade',
            )
    except Exception as _v5te:
        log_msg(f'      🌊 [FLOW-RAW-TRACK] error: {_v5te}', 'warning')

    # v14.3 Fix C: config-driven session/atr (default = strict behavior)
    _v5_allow_asia = bool(globals().get('FLOW_ALLOW_ASIA_OB', False))
    if _v5_allow_asia and session == 'ASIA':
        _v5_req_sess = ('LONDON', 'NEWYORK', 'LONDON_NY_OVERLAP', 'ASIA')
        _v5_min_atr = 0.55
    else:
        _v5_req_sess = ('LONDON', 'NEWYORK', 'LONDON_NY_OVERLAP')
        _v5_min_atr = 0.7

    # v14.5 FIX: signature-adaptive call to check_flow_entry
    try:
        import inspect as _v5_insp
        _v5_sig_obj = _v5_insp.signature(check_flow_entry)
        _v5_params = list(_v5_sig_obj.parameters.keys())
        _v5_has_var_kw = any(
            _p.kind == _v5_insp.Parameter.VAR_KEYWORD
            for _p in _v5_sig_obj.parameters.values()
        )
        _v5_has_var_pos = any(
            _p.kind == _v5_insp.Parameter.VAR_POSITIONAL
            for _p in _v5_sig_obj.parameters.values()
        )
    except Exception:
        _v5_params = []
        _v5_has_var_kw = True
        _v5_has_var_pos = True

    _v5_all_kw = {
        'current_price': current_price,
        'current_session': session,
        'current_atr': _atr_pips,
        'require_session': _v5_req_sess,
        'min_atr': _v5_min_atr,
        'candles_recent': _candles,
        'require_confirmation': True,
        'min_confirmations': 1,
        'require_rejection': False,  # v9.3.5: test flow không cần wick rejection
    }

    if _v5_has_var_kw:
        _v5_used_kw = _v5_all_kw
    else:
        _v5_used_kw = {k: v for k, v in _v5_all_kw.items() if k in _v5_params}
        _v5_skipped = [k for k in _v5_all_kw if k not in _v5_params]
        if _v5_skipped:
            log_msg(
                f'      🌊 [FLOW] check_flow_entry: skipped unsupported kwargs {_v5_skipped}',
                'trade',
            )

    try:
        _signal = check_flow_entry(_patterns, **_v5_used_kw)
    except Exception as _v5ce:
        log_msg(
            f'      🌊 [FLOW] check_flow_entry error: '
            f'{type(_v5ce).__name__}: {_v5ce} '
            f'(kwargs_used={list(_v5_used_kw.keys())}, sig_params={_v5_params})',
            'warning',
        )
        return None

    if not _signal:
        # v14.3 Fix A: log exact reject reason
        if session not in _v5_req_sess:
            log_msg(
                f'      🌊 [FLOW] REJECT: session {session} not in {_v5_req_sess} '
                f'(FLOW_ALLOW_ASIA_OB={_v5_allow_asia})',
                'trade',
            )
        elif _atr_pips < _v5_min_atr:
            log_msg(
                f'      🌊 [FLOW] REJECT: ATR {_atr_pips:.2f}p < {_v5_min_atr}p min',
                'trade',
            )
        else:
            # v14.6 DEBUG: diagnose which patterns pass/fail each sub-condition
            _v5_diag = {
                'total': len(_patterns),
                'age_ok': 0, 'age_fail': 0,
                'dist_ok': 0, 'dist_fail': 0,
                'has_rej_wick': 0, 'no_rej_wick': 0,
            }
            _v5_max_age = 100  # default
            _v5_tol_pips = 2.5  # v9.3.5: 0.5→2.5 (match check_flow_entry)
            for _v5_dp in _patterns:
                try:
                    _v5_dp_age = int(getattr(_v5_dp, 'age_bars', 999) or 999)
                    _v5_dp_high = float(getattr(_v5_dp, 'high', 0) or 0)
                    _v5_dp_low = float(getattr(_v5_dp, 'low', 0) or 0)
                    _v5_dp_dir = str(getattr(_v5_dp, 'direction', '') or '')
                    # Age check
                    if _v5_dp_age <= _v5_max_age:
                        _v5_diag['age_ok'] += 1
                    else:
                        _v5_diag['age_fail'] += 1
                    # Distance check
                    if _v5_dp_high > 0 and _v5_dp_low > 0:
                        if _v5_dp_dir == 'call':
                            _v5_dp_dist = abs(current_price - _v5_dp_low) * 10000
                        else:
                            _v5_dp_dist = abs(current_price - _v5_dp_high) * 10000
                        if _v5_dp_dist <= _v5_tol_pips:
                            _v5_diag['dist_ok'] += 1
                        else:
                            _v5_diag['dist_fail'] += 1
                    # Rejection wick check (last candle)
                    if _candles:
                        _v5_last_c = _candles[-1]
                        _v5_lc_o = float(_v5_last_c.get('open', 0))
                        _v5_lc_h = float(_v5_last_c.get('high', 0))
                        _v5_lc_l = float(_v5_last_c.get('low', 0))
                        _v5_lc_cl = float(_v5_last_c.get('close', 0))
                        _v5_lc_rng = _v5_lc_h - _v5_lc_l
                        if _v5_lc_rng > 0:
                            if _v5_dp_dir == 'call':
                                _v5_lc_wk = min(_v5_lc_o, _v5_lc_cl) - _v5_lc_l
                            else:
                                _v5_lc_wk = _v5_lc_h - max(_v5_lc_o, _v5_lc_cl)
                            if _v5_lc_wk / _v5_lc_rng >= 0.30:
                                _v5_diag['has_rej_wick'] += 1
                            else:
                                _v5_diag['no_rej_wick'] += 1
                except Exception:
                    continue
            log_msg(
                f'      🌊 [FLOW-DIAG] patterns={_v5_diag["total"]} | '
                f'age_ok={_v5_diag["age_ok"]} age_fail={_v5_diag["age_fail"]} '
                f'(max_age={_v5_max_age}) | '
                f'dist_ok={_v5_diag["dist_ok"]} dist_fail={_v5_diag["dist_fail"]} '
                f'(tol={_v5_tol_pips}p) | '
                f'rej_wick={_v5_diag["has_rej_wick"]} no_rej={_v5_diag["no_rej_wick"]}',
                'trade',
            )
            log_msg(
                f'      🌊 [FLOW] REJECT: check_flow_entry returned None '
                f'(patterns={len(_patterns)}, session OK, atr OK) — see FLOW-DIAG above',
                'trade',
            )
        return None

    # Track shadow (signal passed entry filter)
    # [FIX v18.x] Chỉ track nếu CHƯA track ở raw loop (tránh trùng)
    try:
        _sig_pid = str(_signal.get('pattern_id', ''))
        if _sig_pid not in _v5_raw_tracked_ids:
            _flow_tracker.track(
                _signal, current_price=current_price,
                session=session, regime=regime, expiry_sec=120,
            )
            log_msg(f'      🌊 [FLOW-TRACK-ACCEPT] {_sig_pid} (not in raw)', 'trade')
        # else: đã track trong raw loop, không track lại
    except Exception:
        pass

    # LIVE check
    try:
        _signal['is_live'] = bool(_flow_router.is_live(_signal['pattern_id']))
    except Exception:
        _signal['is_live'] = False

    log_msg(
        f'      🌊 [FLOW-ACCEPT] {_signal.get("pattern_id", "?")} '
        f'{str(_signal.get("direction", "?")).upper()} '
        f'(strength={float(_signal.get("strength", 0.5)):.2f}, '
        f'live={_signal.get("is_live", False)})',
        'trade',
    )

    return _signal


def _v13_discovery_cycle(df, momentum_info, regime, session, scan_context):
    """Classify current market state -> cluster_id -> track pending."""
    try:
        from strategies.discovery import get_engine
        from strategies.features import extract_bar_features
    except ImportError:
        return None
    try:
        engine = get_engine()
    except Exception:
        return None
    if not engine.trained:
        return None
    if df is None or not hasattr(df, 'columns') or len(df) < 69:
        return None

    try:
        feats = extract_bar_features(df)
        if not feats:
            return None

        if isinstance(momentum_info, dict):
            for key in ('rsi', 'stoch'):
                val = momentum_info.get(key)
                if val is not None:
                    try:
                        feats[key] = float(val)
                    except (TypeError, ValueError):
                        pass

        cluster_id = engine.classify(feats)
        if cluster_id is None:
            return None

        cs = engine.stats.get(cluster_id)
        if cs and cs.best_n > 0:
            log_msg(
                f"      DISCOVERY cluster=#{cluster_id} "
                f"best={cs.best_direction} WR={cs.best_wr:.1%} n={cs.best_n}",
                "debug",
            )
        else:
            log_msg(f"      DISCOVERY cluster=#{cluster_id} (new)", "debug")

        if isinstance(scan_context, dict):
            scan_context['_v13_cluster_id'] = cluster_id
            scan_context['_v13_features'] = feats

        return cluster_id
    except Exception as _de:
        log_msg(f"      WARN DISCOVERY: {_de}", "warning")
        return None


# ══════════════════════════════════════════════════════════════════
# [v18] FLOW WEIGHTED VOTE — safety-first, default trade
# ══════════════════════════════════════════════════════════════════
def _v18_flow_vote(candle_dir, candle_stars, flow_sig):
    """Weighted voting: Candle 0.85 + Flow 0.15.
    Returns: (action, stake_mult, reason)
    """
    try:
        if not FLOW_VOTING_ENABLED:
            return 'trade', 1.0, "flow_voting_disabled"
        if FLOW_VOTING_DRY_RUN:
            return 'trade', 1.0, "flow_dry_run_skip_blocked"
        if not flow_sig or not isinstance(flow_sig, dict):
            return 'trade', 1.0, "no_flow_signal"
        if not candle_dir:
            return 'trade', 1.0, "no_candle_dir"
        
        _flow_dir = str(flow_sig.get('direction', '')).lower()
        _flow_str = float(flow_sig.get('strength', 0.0))
        _flow_live = bool(flow_sig.get('is_live', False))
        _flow_pid = str(flow_sig.get('pattern_id', '?'))[:20]
        
        if _flow_dir not in ('call', 'put'):
            return 'trade', 1.0, "flow_dir_invalid"
        if _flow_str < FLOW_MIN_STRENGTH:
            return 'trade', 1.0, f"flow_str_low({_flow_str:.2f}<{FLOW_MIN_STRENGTH})"
        
        _candle_score = min(1.0, float(candle_stars) / 5.0)
        _candle_dir_lc = str(candle_dir).lower()
        
        if _candle_dir_lc == _flow_dir:
            # CÙNG CHIỀU: Tăng stake hoặc tăng độ tự tin
            # Nếu Flow là LIVE (đã được chứng minh thắng >55%), tăng stake 20%
            _boost = 1.2 if _flow_live else 1.0
            return 'trade', _boost, f"flow_align({_flow_pid},str={_flow_str:.2f},live={_flow_live},boost={_boost}x)"
        else:
            # NGƯỢC CHIỀU: Flow chống lại Candle
            # Nếu Flow LIVE ngược chiều -> Cảnh báo đỏ, chỉ trade nếu Candle thật sự mạnh (4 sao)
            if _flow_live:
                if candle_stars >= 4:
                    return 'trade', 0.5, f"flow_oppose_live_but_candle_strong({_flow_pid},stake=0.5x)"
                else:
                    return 'skip', 0.0, f"flow_oppose_live_skip({_flow_pid},candle_stars={candle_stars})"
            
            # Flow SHADOW ngược chiều -> Phạt nhẹ
            _vote_diff = _candle_score - FLOW_VOTE_WEIGHT * _flow_str
            if _vote_diff < FLOW_OPPOSE_SKIP_THRESHOLD:
                return 'skip', 0.0, f"flow_oppose_weak_skip(diff={_vote_diff:.2f})"
            else:
                return 'trade', FLOW_OPPOSE_STAKE_MULT, f"flow_oppose_weak_stake_50%"
    except Exception as _v18_e:
        return 'trade', 1.0, f"v18_error({_v18_e})"

def _emit_trade_debug_event(event, scan_context=None, **details):
    context = scan_context or {}
    payload = {
        "ts": datetime.now().astimezone().isoformat(timespec="milliseconds"),
        "run_id": context.get("run_id"),
        "scan_id": context.get("scan_id"),
        "candle_ts": context.get("candle_ts"),
        "m5_pos": context.get("m5_pos"),
        "direction": context.get("direction"),
        "pattern": context.get("pattern"),
        "patterns": context.get("patterns", []),
        "stars": context.get("stars"),
        **details,
    }
    if event in {"signal_order_succeeded", "signal_order_failed"}:
        log_scan_event(context, event, **details)
    try:
        log_trade_debug(event, **payload)
    except Exception:
        logging.exception(
            "Unable to write trade debug event %s (run_id=%s, scan_id=%s)",
            event,
            payload["run_id"],
            payload["scan_id"],
        )


def _emit_gate_event(
    scan_context,
    gate,
    outcome,
    reason,
    *,
    fallback=False,
    evaluated=True,
    **details,
):
    log_scan_event(
        scan_context,
        "gate_decision",
        gate=gate,
        outcome=outcome,
        reason=str(reason),
        fallback=bool(fallback),
        evaluated=bool(evaluated),
        **details,
    )
    _emit_trade_debug_event(
        "gate_decision",
        scan_context,
        gate=gate,
        outcome=outcome,
        reason=str(reason),
        fallback=bool(fallback),
        evaluated=bool(evaluated),
        **details,
    )


from strategies.strategy_369 import (
    Strategy369Config, evaluate_369_pinbar, evaluate_369_fakey,
    trend_369, volume_confirmed,
)
from strategies.price_action import (
    # Classic patterns
    pattern_M, pattern_2_rau_nguoc, pattern_3R,
    pattern_pinbar, pattern_engulfing, pattern_star,
    pattern_inside_bar, pattern_doji, pattern_railway,
    pattern_spinning_top, is_valid_signal_candle,
    evaluate_break_and_retest,
    log_candle_metrics,
    # Advanced patterns (mới thêm)
    pattern_liquidity_sweep_pinbar,
    pattern_3bar_exhaustion,
    pattern_three_line_strike,
    pattern_three_methods,
    pattern_fakey,
    pattern_inside_bar_cluster,
)
# main.py — đầu file, trong block import strategies.filters

# ═══════════════════════════════════════════════════════════════
# main.py — thêm function này ở chỗ các function khác
# (VD: ngay dưới các def khác, KHÔNG phải top-level)
# ═══════════════════════════════════════════════════════════════
from strategies.features import extract_bar_features
from strategies.regime import classify_regime
from strategies.meta_labeler import MetaLabeler
import logging
logger = logging.getLogger(__name__)


def should_take_signal(
    signal,
    df,
    regime: str,
    meta_labeler: MetaLabeler,
) -> tuple[bool, float, str]:
    """
    Gate: dùng meta-labeler để quyết định có trade không.

    Returns:
        (should_trade, p_win, reason)
    """
    if df is None or len(df) < 5:
        return True, 0.5, "df_none_failopen"

    if signal is None:
        return False, 0.0, "no_signal"

    # Chuẩn hóa: detector có thể trả str hoặc dict
    if isinstance(signal, str):
        direction = signal
        pattern_id = "unknown"
        meta = {}
    elif isinstance(signal, dict):
        direction = signal.get("direction")
        pattern_id = signal.get("pattern_id", "unknown")
        meta = signal.get("meta", {})
    else:
        return False, 0.0, f"bad_signal_type:{type(signal).__name__}"

    if direction not in ("call", "put"):
        return False, 0.0, f"bad_direction:{direction}"

    # Extract features cho bar hiện tại
    try:
        feats = extract_bar_features(df) or {}
    except Exception as e:
        logger.warning(f"[GATE] feature extract fail: {e}")
        feats = {}

    # Gộp meta từ detector vào feature vector
    merged_feats = {**feats, **meta}

    # Predict P(win)
    try:
        p_win = float(meta_labeler.predict_proba(merged_feats, pattern_id))
    except Exception as e:
        logger.warning(f"[GATE] meta_labeler fail: {e}")
        p_win = 0.50

    # Ngưỡng động theo regime
    if regime == "TREND":
        threshold = 0.58
    elif regime == "RANGE":
        threshold = 0.62
    elif regime == "VOLATILE":
        threshold = 0.66
    else:   # QUIET / unknown
        threshold = 0.62

    if p_win < threshold:
        return False, p_win, (
            f"below_threshold: p={p_win:.3f} < {threshold:.2f} "
            f"(regime={regime}, pattern={pattern_id})"
        )

    return True, p_win, f"pass: p={p_win:.3f} >= {threshold:.2f}"
# Trong main.py, sau khi tất cả filter pass và pattern fire: mới thêm lên trên
from strategies.filters import (
    check_gap, check_atr, check_ema, check_m5_trend,
    check_contra_m5_breakout, check_zone_state_conflict,
    check_momentum_extreme_confirmation,
    # v8.10: M1 sideways detection
    check_m1_sideways,
    is_m1_consolidation, is_m1_chop, is_m1_range_structure,
    is_m1_tight_box, is_m1_bb_squeeze,
    get_m1_swing_structure, get_m1_consolidation_diag,
    is_m1_tight_box_adaptive,  # v8.12: fix NameError from tracker
    # ▼▼▼ THÊM 3 DÒNG NÀY ▼▼▼
    should_block_by_tick_rejection,
    should_use_early_entry,
    apply_tick_weight_modifier,
)
# v9.4.1: Strict Tweezer validation cho Tweezer-ALONE
try:
    from strategies.price_action_patch import pattern_tweezer_with_trend
    _TWEEZER_STRICT_OK = True
except ImportError:
    pattern_tweezer_with_trend = None
    _TWEEZER_STRICT_OK = False


from strategies.strat_visual_matcher import (
    CONTINUATION_PATTERN_NAMES as STRAT_CONTINUATION_PATTERNS,
    REVERSAL_PATTERN_NAMES as STRAT_REVERSAL_PATTERNS,
    match_strat_template,
)
from trading.executor import execute_trade, get_trade_result, cleanup_old_results
from trading.risk_manager import RiskManager
from trading.stats_manager import StatsManager
from trading.tick_momentum import TickMomentumTracker
from trading.ai_meta_labeler import AIMetaLabeler
from trading.pattern_evolver import get_pattern_evolver, evaluate_discovery_edge

# v9.3 FIX: cache evolver instance — tránh gọi get_pattern_evolver() mỗi pattern mỗi scan
try:
    _EVOLVER_INSTANCE = get_pattern_evolver()
except Exception:
    _EVOLVER_INSTANCE = None
from trading.atr_scaler import get_atr_scaled_params, compute_middle_rr_threshold
from trading.market_structure import analyze_market_structure, market_structure_snapshot
from trading.zone_policy import (
    get_zone_direction,
    find_aligned_touched_edge_zone,
    has_minor_zone_trend_alignment,
    is_counter_edge_breakout_confirmed,
    is_countertrend_confirmation_sufficient,
    is_minor_zone_soft_pass_eligible,
    is_middle_zone_countertrend_confirmed,
    is_middle_zone_label,
)
from strategies.shadow_mode import ShadowMode, ShadowSignal
from strategies.cold_start import evaluate as cold_start_eval

try:
    from trading.knowledge_brain import KnowledgeBrain
    _HAS_KNOWLEDGE_BRAIN = True
except ImportError as _kb_err:
    _HAS_KNOWLEDGE_BRAIN = False
    logging.warning(f"knowledge_brain import failed: {_kb_err}")

try:
    from trading.momentum_analyzer import (
        detect_overextended, format_metrics, get_adaptive_momentum_cfg,
        CFG as MOMENTUM_CFG,
    )
    _HAS_MOMENTUM = True
except ImportError as _mom_err:
    _HAS_MOMENTUM = False
    logging.warning(f"momentum_analyzer import failed: {_mom_err}")

try:
    from trading.adaptive_brain import AdaptiveMetaBrain
    _HAS_META_BRAIN = True
except ImportError as _mb_err:
    _HAS_META_BRAIN = False
    logging.warning(f"adaptive_brain import failed: {_mb_err}")

from dashboard.web import (
    DashboardState,
    prepare_chart_candles,
    prepare_live_chart_candle,
    start_dashboard,
)
from licensing.client import DEFAULT_SERVER_URL, LicenseClient, LicenseLimitExceeded
from pattern_audit import log_pattern_scan, log_scan_event

# v9.4 BRAIN STACKING
try:
    from brain_stacking import get_scorer as _v94_get_scorer
    _v94_scorer = _v94_get_scorer()
    print(f"[v9.4] Brain scorer loaded: stacking={_v94_scorer.meta.trained}, buffer={len(_v94_scorer.sample_buffer_X)}")
except Exception as _v94_err:
    import logging as _v94_log
    _v94_log.warning(f"[v9.4] Brain scorer load failed: {_v94_err}")
    _v94_scorer = None


# ============ CẤU HÌNH CHÍNH ============

# ============ 2. GLOBAL CONFIGURATION & FEATURE FLAGS ============
TRADING_ASSET = ASSET  # v9.3 FIX: dùng config, không hardcode
OPTION_TYPE = (
    "BINARY"
    if _HAS_BROKER_FRAMEWORK
    and USE_BROKER_FRAMEWORK
    and get_broker_name() == "deriv"
    else "TURBO"
)
# ============================================================
# v9.2 OTC GUARD — BẢO VỆ 3 LỚP
# Đảm bảo bot KHÔNG BAO GIỜ trade OTC dù config/broker có lỗi
# ============================================================
_is_otc_asset = is_otc_asset


def _assert_not_otc(asset, context="init"):
    """Fail closed if an OTC asset reaches startup validation."""
    if _is_otc_asset(asset):
        raise RuntimeError(
            f"[OTC-GUARD:{context}] OTC asset {asset!r} is disabled"
        )

# v9.3 FIX: validate at startup
_assert_not_otc(TRADING_ASSET, context="startup")


TRADE_EXPIRY_MINUTES = 1
TRADE_EXPIRY_SECONDS = TRADE_EXPIRY_MINUTES * 60
PIP_SIZE = 0.0001
M15_CANDLE_NUMBER = 80
MAX_LIVE_SCAN_START_DELAY_SECONDS = 6
MAX_LIVE_ENTRY_DELAY_SECONDS = 20
RR_RELAX_FACTOR = 0.7

HIGH_FREQ_M1_MODE = False  # Bật True để vào gần như phần lớn nến M1 có động lượng
PRO_FAST_MODE = True
PRO_FAST_CORE_PATTERNS = {
    'AI_Alpha', 'Tick8s_Golden', 'M1_Candle_Flow', 'Micro_Flow', 'VWAP_MeanRev', 'Tick_Absorption', 'FVG_Pullback', 'OrderBlock', 'CompressionBreakout', 'TightBox_BreakRetest',
    'LiquiditySweep', 'Engulfing', 'MornStar', 'Star',
    'Tweezer', 'Mau-M', 'BreakRetest', '3Inside', 'Marubozu', 'BeltHold',
    # Thêm các pattern mới
    'Fakey', '3BarExhaustion', 'ThreeLineStrike', 'ThreeMethods',
    'InsideCluster', 'Railway', 'Pinbar', 'Piercing', 'Tasuki',
    # Thêm các biến thể Strat
    'Strat_212_BullCont', 'Strat_212_BearCont',
    'Strat_212_BullRev', 'Strat_212_BearRev',
    'Strat_312_BullRev', 'Strat_312_BearRev',
    'Strat_322_BullRev', 'Strat_322_BearRev',
    'Strat_Rev13_Bull', 'Strat_Rev122_Bull', 'Strat_Rev122_Bear',
}
ENABLE_OVERRIDE = True
ENABLE_SESSION_FILTER = True
ENABLE_REGIME_DETECT = True
ENABLE_REGIME_RANGE_SANITY = True
ENABLE_LEARNING_FILTERS = True
LEARNING_MIN_PATTERN_SAMPLES = 5
ENABLE_M1_SIDEWAYS_DETECTION = True
M1_SIDEWAYS_MODE = "log"
M1_SIDEWAYS_CONFIG = {
    'consolidation_lookback': 10,
    'consolidation_range_mult': 1.5,
    'chop_lookback': 5,
    'chop_min_consistency': 0.4,
    'swing_lookback': 5,
    'swing_range_ratio': 0.4,          # ← THÊM
    'tight_box_lookback': 8,
    'tight_box_pips': 4.0,  # v8.15 FIX-3b (fallback nới)
    'bb_period': 20,
    'bb_percentile': 0.25,
    'bb_history': 20,
}

# ============ v8.7.R2: ATR-NORMALIZED CONFLUENCE ============
ENABLE_ATR_NORMALIZED_CONFLUENCE = True
ATR_NORM_LOOKBACK = 3
ATR_NORM_WEAK_THRESHOLD = 0.7
ATR_NORM_STRONG_THRESHOLD = 1.5
ATR_NORM_VERY_STRONG_THRESHOLD = 2.0

# ============ v8.7.R2: EXHAUSTION-REVERSAL ============
ENABLE_EXHAUSTION_REVERSAL = True
M15_EXTENDED_THRESHOLD = 1.5
M5_COMPRESSION_RATIO = 0.5
M15_HIGH_RELAXED_STARS = 3
M5_COMPRESSION_LOOKBACK = 5
M15_CONTAINMENT_TOLERANCE = 0.0001

REGIME_RANGE_LOOKBACK = 20
REGIME_RANGE_ATR_PERIOD = 14
REGIME_RANGE_ATR_SCALE = 0.5
REGIME_RANGE_CONFIDENCE_SCALE = 1.5

ENABLE_WEEKEND_GUARD = True
ENABLE_STALE_GUARD = True
STALE_THRESHOLD = 5
STALE_SLEEP_SECONDS = 120

# ============ CONFIRMED SWING / MARKET STRUCTURE ============
ENABLE_MARKET_STRUCTURE = True
STRUCTURE_SWING_LEFT = 3
STRUCTURE_SWING_RIGHT = 3
STRUCTURE_MIN_PROMINENCE = 0.0002
STRUCTURE_EQUAL_TOLERANCE = 0.00003
STRUCTURE_BOS_BUFFER = 0.00002
ENABLE_SWING_RETEST_CONFIRMATION = True
STRUCTURE_RETEST_TOLERANCE = 0.00015
STRUCTURE_RETEST_MAX_BARS = 5
SWING_RETEST_STAR_BONUS = 1
_market_structure_last_logged = {}

ENABLE_WEIGHTED_CONFLICT = True
CONFLICT_DIFF_MIN = 1.0

ENABLE_M5_M15_CONFLUENCE = True

TRADE_ASIA = True
TRADE_LATE_NY = True
ASIA_MEAN_REVERSION_MIN_ZONE = 1
LATE_NY_MIN_SETUP = 2

NO_VOTE_PATTERNS = {'InsideBar', 'Doji', 'SpinningTop', 'InsideCluster'}

MARUBOZU_MIN_BODY_RATIO = 0.70
MARUBOZU_MAX_WICK_RATIO = 0.15
ENABLE_MOMENTUM_PA_PATTERN = True
MOMENTUM_PA_MIN_BODY_PIPS = 2.5
MOMENTUM_PA_MIN_BODY_RATIO = 0.60

MIN_STARS_FOR_OPPOSITE_M5         = 3
MIN_STARS_FOR_VOLUME_BYPASS       = 3   # v9.8: 2 → 3 (bypass F2 cần setup mạnh)
ENABLE_F2_STRICT = True

# v8.13: TICK-SURGE bypass flag — reset mỗi scan cycle, set khi surge, đọc ở F2
_TICK_SURGE_BYPASS_FLAG = {'active': False}
F2_STRICT_MIN_SETUP_STARS = 4
# v9.7 CRITICAL: stake $1 → cần setup mạnh hơn để bù rủi ro cao
MIN_STARS_FOR_WEAK_PA             = 3   # 2 → 3
MIN_STARS_FOR_M5_M15_CONFLICT     = 3   # 2 → 3
MIN_STARS_FOR_NO_ZONE_CONFLUENCE  = 4   # 3 → 4 (yêu cầu 4★ nếu không có zone)
MIN_STARS_FOR_SIDEWAYS            = 3   # 2 → 3
MIN_SETUP_STARS_TO_TRADE          = 3   # mới: minimum global 3★

PA_SCALE = {0: 0, 1: 1, 2: 2, 3: 3}


# ═══════════════════════════════════════════════════════════════════════
# v4.0 PATCH: Pattern weight theo chất lượng thực tế
# - Dùng PA_WEIGHT thay PA_SCALE khi caller truyền pa_names (list)
# - PA_SCALE giữ nguyên cho backward compat (caller truyền int)
# - Weight dựa trên phân tích log: pattern mạnh = 1.3-1.5, yếu = 0.5-0.8
# ═══════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════
# v9.5 CRITICAL FIX — PA_WEIGHT dựa trên WR THỰC (16,386 lệnh)
# 
# Với payout 85%, cần WR >= 56% để hòa vốn. Pattern WR < 55% → gần như random.
# Data 30 ngày:
#   Tweezer alone             WR=43%  n=189    → weight 1.05 (giảm còn 0.30)
#   Tweezer+OrderBlock+FVG    WR=48%  n=6684   → 3 pattern đều giảm
#   Star+MornStar+FVG         WR=34%  n=56     → BLACKLIST
#   369                       WR=60%  n=47     → boost 1.6
#   MornStar+3Inside          WR=56%  n=84     → giữ
# ══════════════════════════════════════════════════════════════════════
PA_WEIGHT = {
    # ═══ BOOST — có edge thực (WR > 55%) ═══
    '369-Pinbar': 1.80,           # WR 60% → boost mạnh
    '369-Fakey': 1.50,            # ~60%
    '3Inside': 1.20,              # MornStar+3Inside WR 56%

    # ═══ NEUTRAL — WR 50-55% (giữ nhẹ, chỉ dùng khi có confluence khác) ═══
    'Mau-M': 1.00,                # WR 53%
    'EveStar': 0.90,              # WR 53%
    'EveningStar': 0.90,          # mirror
    'Piercing': 0.80,             # ~52%
    'DarkCloudCover': 0.80,       # ~52%
    'Engulfing': 0.90,            # WR 54% (Engulfing+Tweezer+Marubozu)
    'LiquiditySweep': 0.90,
    'Pinbar': 0.80,
    'Railway': 0.70,
    'BreakRetest': 0.90,          # ~54%
    'TightBox_BreakRetest': 0.60, # ~52-55% combo
    'AI_Alpha': 0.70,
    'Tick8s_Golden': 0.80,
    'M1_Candle_Flow': 0.70,
    'Micro_Flow': 0.80,
    'VWAP_MeanRev': 1.10,         # mean-reversion có edge thực
    'Tick_Absorption': 0.90,

    # ═══ DOWNGRADE MẠNH — WR < 50% (âm tiền!) ═══
    'Star': 0.80,                 # WR 47% trong combo
    'MornStar': 0.80,             # WR 47% trong combo
    'Marubozu': 0.60,             # WR 47% trong combo
    'BeltHold': 0.55,             # WR 47-52%
    'Tweezer': 0.30,              # WR 43% (!) — nhiễm độc mọi combo
    'FVG_Pullback': 0.50,         # WR 34-48% — không có edge trên M1
    'OrderBlock': 0.50,           # WR 48% — không có edge trên M1
    'CompressionBreakout': 0.60,  # ~50%
    '3BarExhaustion': 0.60,
    'Fakey': 0.60,
    'ThreeLineStrike': 0.50,
    'ThreeMethods': 0.50,
    '3Soldiers': 0.30,
    'Momentum': 0.50,
    'Tasuki': 0.40,
    '3R': 0.40,
    '2Rau': 0.40,
    '2RauNgược': 0.40,

    # ═══ Strat patterns — giảm mạnh (chưa validate) ═══
    'Strat_22_BullCont': 0.20, 'Strat_22_BearCont': 0.20,
    'Strat_212_BullRev': 0.40, 'Strat_212_BearRev': 0.40,
    'Strat_312_BullRev': 0.40, 'Strat_312_BearRev': 0.40,
    'Strat_322_BullRev': 0.35, 'Strat_322_BearRev': 0.35,
    'Strat_Rev13_Bull': 0.35, 'Strat_Rev13_Bear': 0.35,
    'Strat_Rev122_Bull': 0.35, 'Strat_Rev122_Bear': 0.35,

    # ═══ Neutral / no-vote ═══
    'InsideBar': 0.0, 'InsideCluster': 0.0, 'Doji': 0.0,
    'SpinningTop': 0.0, 'InsideBarCluster': 0.0,
    'TICK_SURGE': 0.50,
    'TIGHT_BOX_BREAKOUT': 0.50,
    'TIGHT_BOX_ARMED': 0.0,
}

# v9.5 CRITICAL — Combo blacklist dựa trên WR thực
# (frozenset các pattern → True nếu phải skip bất kể setup_stars)
COMBO_BLACKLIST = {
    # WR < 45% — tuyệt đối không trade
    frozenset({'Star', 'MornStar', 'FVG_Pullback'}):      "WR 34% n=56",
    frozenset({'Tweezer'}):                                "WR 43% n=189",
    frozenset({'Tweezer', 'Marubozu'}):                    "WR 0% n=6",
    # WR 45-48% — gần random, giảm thiểu
    frozenset({'Star', 'MornStar', 'Marubozu', 'BeltHold'}): "WR 47% n=673",
    frozenset({'Star', 'MornStar', 'Tweezer'}):            "WR 48% n=179",
    # v9.8 FIX: bổ sung combo tệ từ data (ước tính)
    frozenset({'Tweezer', 'OrderBlock'}):                  "WR ~47% est",
    frozenset({'OrderBlock', 'FVG_Pullback'}):             "WR ~48% est",
}

# v9.5 — Weight penalty khi 2 pattern thuộc combo WR thấp kết hợp
COMBO_PENALTY = {
    frozenset({'Tweezer', 'OrderBlock', 'FVG_Pullback'}): 0.55,  # WR 48% n=6684 → weight × 0.55
    frozenset({'Tweezer', 'OrderBlock'}):                 0.65,
    frozenset({'Tweezer', 'FVG_Pullback'}):               0.75,
    frozenset({'OrderBlock', 'FVG_Pullback'}):            0.70,
}
DEFAULT_PA_WEIGHT = 0.7  # fallback


def _get_pa_weight(pa_names):
    group_map = {}  # pattern → group
    for idx, group in enumerate(PA_CORRELATION_GROUPS):
        for name in group:
            group_map[name] = idx
    
    group_weights = {}  # group → max weight
    standalone = 0.0
    
    for name in pa_names:
        if name in NO_VOTE_PATTERNS:
            continue
        weight = PA_WEIGHT.get(name, 0.7)
        if name in group_map:
            gidx = group_map[name]
            group_weights[gidx] = max(group_weights.get(gidx, 0.0), weight)
        else:
            standalone += weight
    
    return min(sum(group_weights.values()) + standalone, 3.0)


# ═══════════════════════════════════════════════════════════════════════
# v10.0 PATCH: Adaptive PA_WEIGHT — đọc từ KnowledgeBrain
# - Weight cố định PA_WEIGHT → điều chỉnh ±30% theo KB score
# - Fallback về static nếu KB không available
# - Có thể rollback bằng cách xóa 2 hàm này
# ═══════════════════════════════════════════════════════════════════════
def _get_pa_weight_adaptive(pa_names, action, context):
    """v10.0: Tính weight có adaptive từ KB posterior.
    
    Args:
        pa_names: list tên pattern (có thể None)
        action: 'call' | 'put'
        context: dict (regime, session, zone_stars, trend_m5, ...)
    
    Returns: float ∈ [0, 3.0]
    """
    if not pa_names:
        return 0.0
    
    # Nếu KB không available → fallback static
    _kb = globals().get("_knowledge_brain")
    if not ENABLE_KNOWLEDGE_BRAIN or _kb is None:
        return _get_pa_weight(pa_names)
    
    # Dedup theo group (giữ logic cũ)
    group_map = {}
    try:
        for idx, group in enumerate(PA_CORRELATION_GROUPS):
            for name in group:
                group_map[name] = idx
    except NameError:
        pass
    
    group_weights = {}  # group_idx → (weight, name)
    standalone = 0.0
    
    for name in pa_names:
        if name in NO_VOTE_PATTERNS:
            continue
        
        base = PA_WEIGHT.get(name, 0.7)
        
        # Lấy KB score cho pattern này
        try:
            kb_score, fallback, _err = _knowledge_brain.score_with_status(
                name, action, context or {}, source="live"
            )
        except Exception:
            kb_score = 0.5
            fallback = True
        
        # v9.8 CRITICAL FIX: KB fallback (chưa có data) → TIN static PA_WEIGHT.
        # Trước đây kb_score=0.5 → 0.5 < 0.52 → cắt 65% weight cho MỌI pattern mới
        # → bot không bao giờ đạt 3★ → skip vô ích hàng loạt.
        if fallback or kb_score is None:
            adaptive = base            # TIN static PA_WEIGHT (đã phản ánh WR thực)
        elif kb_score < 0.52:
            adaptive = base * 0.35
        elif kb_score < 0.55:
            adaptive = base * 0.50
        elif kb_score < 0.58:
            adaptive = base * 0.75
        elif kb_score < 0.62:
            adaptive = base * 1.00
        else:
            adaptive = base * 1.15

        # Tự động điều chỉnh trọng số PA_WEIGHT theo phân hạng tiến hóa (PatternEvolver)
        # v9.3 HOTFIX: dùng cached instance, không gọi get_pattern_evolver() mỗi pattern
        try:
            _ev_inst = _EVOLVER_INSTANCE
            if _ev_inst is not None:
                _ev_st = getattr(_ev_inst, "state", {}) or {}
                if name in (_ev_st.get("elite_pa") or []):
                    adaptive *= 1.30
                elif name in (_ev_st.get("quarantine_pa") or []):
                    adaptive *= 0.70
        except Exception:
            pass
        
        if name in group_map:
            gidx = group_map[name]
            prev = group_weights.get(gidx, (0.0, ""))
            if adaptive > prev[0]:
                group_weights[gidx] = (adaptive, name)
        else:
            standalone += adaptive
    
    total = sum(w for w, _ in group_weights.values()) + standalone
    if len(pa_names) >= 2 and any(n in ('LiquiditySweep', '369-Pinbar') for n in pa_names):
        total += 0.35
    
    # ═══ v9.4 FIX: Market Instinct + Micro-VWAP phải được vote ═══
    # Trước đây 2 tín hiệu này bị bỏ qua → PUT yếu thắng CALL mạnh.
    _mi = context.get("market_instinct", {}) if isinstance(context, dict) else {}
    _vwap = context.get("micro_vwap", {}) if isinstance(context, dict) else {}
    _mi_dir = _mi.get("fav_dir") if isinstance(_mi, dict) else None
    _mi_stance = str(_mi.get("stance", "")).upper() if isinstance(_mi, dict) else ""
    _vwap_z = 0.0
    if isinstance(_vwap, dict):
        try: _vwap_z = float(_vwap.get("z_score", 0.0) or 0.0)
        except (TypeError, ValueError): _vwap_z = 0.0
    
    if _mi_dir == action and _mi_stance in ("BOUNCE_ARENA", "DAO_CHIEU_BIEN",
                                             "THUAN_SONG_CALL", "THUAN_SONG_PUT"):
        total += 1.2
    elif _mi_dir and _mi_dir != action and _mi_stance in ("BOUNCE_ARENA", "DAO_CHIEU_BIEN"):
        total -= 0.5
    
    if action == "call" and _vwap_z <= -1.35:
        total += 1.0
    elif action == "put" and _vwap_z >= 1.35:
        total += 1.0
    elif action == "call" and _vwap_z >= 1.35:
        total -= 0.8
    elif action == "put" and _vwap_z <= -1.35:
        total -= 0.8
    
    return min(max(total, 0.0), 3.0)


def _check_combo_blacklist(pa_names):
    """v9.6: exact + subset match. Block combo WR < 50% từ data 30 ngày."""
    try:
        if not pa_names:
            return False, ""
        combo_set = frozenset(pa_names)

        # 1) Exact match — combo đã được đo WR < 50%
        if combo_set in COMBO_BLACKLIST:
            return True, f"COMBO-BLACKLIST: {'+'.join(sorted(combo_set))} ({COMBO_BLACKLIST[combo_set]})"

        # 2) Subset match — combo tệ là subset, trừ khi có pattern mạnh bù
        for _bad, _reason in COMBO_BLACKLIST.items():
            # v9.8b FIX: bỏ điều kiện len<2 — block cả Tweezer+Pinbar (Tweezer 43% WR)
            if _bad.issubset(combo_set):
                _has_strong_buffer = False
                for _n in (combo_set - _bad):
                    if _n in NO_VOTE_PATTERNS:
                        continue
                    if PA_WEIGHT.get(_n, 0) >= 1.3:
                        _has_strong_buffer = True
                        break
                if not _has_strong_buffer:
                    return True, (
                        f"COMBO-BLACKLIST-SUBSET: chứa "
                        f"{'+'.join(sorted(_bad))} ({_reason})"
                    )
        return False, ""
    except Exception:
        return False, ""


def _score_setup_v2_adaptive(pa_names, is_369_present, zone_stars, has_br,
                              action, context):
    """v10.0: Như _score_setup_v2 nhưng dùng adaptive weight.
    
    Args:
        pa_names: list tên pattern
        action: 'call' | 'put'
        context: dict context
    
    Returns: (stars, reason)
    """
    pa_score_raw = _get_pa_weight_adaptive(pa_names, action, context) if pa_names else 0.0
    pa_score = int(pa_score_raw + 0.5)  # round half-up
    
    pa369_score = int(
        is_369_present and (pa_score >= 1 or zone_stars >= 1)
    )
    setup_stars = min(pa_score + pa369_score + zone_stars, 4)
    
    # Combo bonus: >=2 pattern mạnh (dùng static weight để check strong)
    combo = 0
    if pa_names:
        unique = list(set(pa_names))
        strong = sum(
            1 for n in unique
            if PA_WEIGHT.get(n, 0) >= 1.2 and n not in NO_VOTE_PATTERNS
        )
        if strong >= 2 and setup_stars < 4:
            setup_stars += 1
            combo = 1
    
    # BreakRetest floor
    if has_br:
        setup_stars = max(setup_stars, 3)
    
    parts = [f"PA_adapt={pa_score_raw:.2f}->{pa_score}*"]
    if pa369_score:
        parts.append(f"369(+{pa369_score}*)")
    if zone_stars:
        parts.append(f"zone{zone_stars}*")
    if combo:
        parts.append(f"combo(+{combo}*)")
    return setup_stars, " + ".join(parts)



def _score_setup_v2(pa_names, is_369_present, zone_stars, has_br):
    """v4.0: Pattern weight theo chất lượng + combo bonus.
    
    Args:
        pa_names: list tên pattern (có thể None)
        is_369_present: bool
        zone_stars: int (0, 1, 2)
        has_br: bool (có Break&Retest)
    
    Returns: (setup_stars: int, setup_reason: str)
    """
    # 1. Tính PA score từ weight
    pa_score_raw = _get_pa_weight(pa_names) if pa_names else 0.0
    pa_score = int(pa_score_raw + 0.5)  # round half-up
    
    # 2. 369 bonus
    pa369_score = int(
        is_369_present and (pa_score >= 1 or zone_stars >= 1)
    )
    
    # 3. Base stars
    setup_stars = min(pa_score + pa369_score + zone_stars, 4)
    
    # 4. Combo bonus: >=2 pattern mạnh (weight >= 1.2)
    combo_bonus = 0
    if pa_names:
        unique_names = list(set(pa_names))
        strong_count = sum(
            1 for n in unique_names
            if PA_WEIGHT.get(n, 0) >= 1.2 and n not in NO_VOTE_PATTERNS
        )
        if strong_count >= 2 and setup_stars < 4:
            setup_stars += 1
            combo_bonus = 1
    
    # 5. BreakRetest floor
    if has_br:
        setup_stars = max(setup_stars, 3)
    
    # 6. Reason
    parts = [f"PA_weight={pa_score_raw:.1f}→{pa_score}*"]
    if pa369_score:
        parts.append(f"369(+{pa369_score}*)")
    if zone_stars:
        parts.append(f"zone{zone_stars}*")
    if combo_bonus:
        parts.append(f"combo(+{combo_bonus}*)")
    if has_br:
        parts.append("BR_floor=3*")
    setup_reason = " + ".join(parts)
    
    return setup_stars, setup_reason

NEAR_BOTH_TF_BONUS = True
NEAR_VERY_CLOSE_PIPS = 0.5
NEAR_CLOSE_PIPS = 2.0

MIN_ENTRY_TO_OPPOSITE_ZONE_PIPS = 1.5

WEAK_PA_PATTERNS = {'Piercing', '3R'}

STRONG_REVERSAL_PATTERNS = {
    'Marubozu', 'MornStar', '3Soldiers',
    'Engulfing', 'Railway', 'Mau-M', '3Inside', 'Star',
    'BeltHold', 'BreakRetest',
    # v8.11: thêm pattern mới để bypass F2 volume
    'FVG_Pullback', 'OrderBlock', 'LiquiditySweep', 'Fakey',
    '3BarExhaustion', 'Momentum', 'CompressionBreakout', 'TightBox_BreakRetest', 'AI_Alpha', 'Tick8s_Golden',
    'Pinbar', 'Tweezer',
}
# Trong logic NEAR-EDGE-CT (file chứa filter countertrend)
CT_REVERSAL_PATTERNS = {
    # Đã có (reversal mạnh)
    'MornStar', 'EveStar', 'Star', 'Engulfing', 'Mau-M', '3Inside',
    'LiquiditySweep', '369-Pinbar', '369-Fakey',
    'FVG_Pullback', 'OrderBlock', 'BreakRetest',
    # BỔ SUNG: reversal vừa có ngữ cảnh
    'Tweezer',              # double bottom/top — đặc biệt tại zone
    'Piercing',             # nến tăng xuyên ≥50% nến giảm trước
    'DarkCloudCover',       # nếu có
    'BeltHold',             # khi xuất hiện sau xu hướng giảm kéo dài
    'Fakey',                # false break
}
ENABLE_TIGHT_BOX_BREAKOUT_TRACKER = True  # Enabled for testing
from strategies.tight_box_tracker import TightBoxBreakoutTracker
from strategies.TightBox_BreakRetest import detect_tightbox_break_retest
_tight_box_tracker = TightBoxBreakoutTracker()

# ══════════════════════════════════════════════════════════════════════
# v9.6 CRITICAL — Wrap detect_tightbox_break_retest với 4 guard
# Bằng chứng 10 case 2026-12-10:
#   - Case 18:19: entry 1.85p DƯỚI box_low → CHASE → LOSE
#   - Case 17:15: box 4.75p > 3.5p + body/ATR 0.64 → LOSE
#   - Case 16:42, 18:26: body/ATR < 0.8 → LOSE
# ══════════════════════════════════════════════════════════════════════
_v96_orig_detect_tb = detect_tightbox_break_retest

def _v96_strict_detect_tb(box_event, *args, **kwargs):
    # v9.8 FIX: is_tight PHẢI là True — chặn case is_tight=None vẫn fire pattern
    _tight_flag = kwargs.get('is_tight', args[0] if args else None)
    if _tight_flag is not True:
        log_msg(f"      ⛔ [TIGHTBOX-STRICT] not_tight({_tight_flag})", "trade")
        return None
    try:
        if isinstance(box_event, dict):
            _dir = str(box_event.get("direction", "")).lower()
            _entry = float(box_event.get("entry_price", 0) or 0)
            _bh = float(box_event.get("box_high", 0) or 0)
            _bl = float(box_event.get("box_low", 0) or 0)
            _body = float(box_event.get("body_pips", 0) or 0)
            _atr = float(box_event.get("atr_pips", 1.0) or 1.0)
            _pip = 0.0001

            # Guard A: box range 1.0-3.5 pips
            _rng_p = (_bh - _bl) / _pip if _bh > _bl else 0.0
            if _rng_p > 3.5:
                log_msg(f"      ⛔ [TIGHTBOX-STRICT] box_too_wide({_rng_p:.1f}p>3.5)", "trade")
                return None
            if _rng_p < 1.0:
                log_msg(f"      ⛔ [TIGHTBOX-STRICT] box_too_tight({_rng_p:.1f}p<1.0)", "trade")
                return None

            # Guard B: body/ATR >= 0.8
            _body_atr = _body / max(_atr, 0.1)
            if _body_atr < 0.8:
                log_msg(f"      ⛔ [TIGHTBOX-STRICT] break_weak(body/ATR={_body_atr:.2f}<0.8)", "trade")
                return None

            # Guard C: KHÔNG CHASE — entry cách box edge <= 0.5 pip
            if _dir == "call":
                _dist = (_entry - _bh) / _pip
            elif _dir == "put":
                _dist = (_bl - _entry) / _pip
            else:
                _dist = None

            if _dist is not None and _dist > 0.5:
                log_msg(
                    f"      ⛔ [TIGHTBOX-STRICT] CHASE dist={_dist:.2f}p>0.5 "
                    f"(range={_rng_p:.1f}p, body/ATR={_body_atr:.2f}) → chờ retest",
                    "trade",
                )
                return None

            if _dist is not None and _dist < -0.3:
                log_msg(f"      ⛔ [TIGHTBOX-STRICT] entry_inside_box(dist={_dist:.2f}p)", "trade")
                return None

            log_msg(
                f"      ✅ [TIGHTBOX-STRICT-PASS] range={_rng_p:.1f}p, "
                f"body/ATR={_body_atr:.2f}, dist={_dist:.2f}p",
                "trade",
            )
    except Exception as _tbw_e:
        log_msg(f"      ⚠️ [TIGHTBOX-STRICT] wrapper err (fail-open): {_tbw_e}", "warning")

    return _v96_orig_detect_tb(box_event, *args, **kwargs)

detect_tightbox_break_retest = _v96_strict_detect_tb
ENABLE_SETUP_4_QUALITY_GATE = True
# Chỉ 6 patterns TOP thực sự tốt
# v9.8 CRITICAL: chỉ pattern WR > 53% mới được giữ 4★.
# Star(47%), MornStar(47%), Marubozu(47%), BeltHold(47-52%),
# FVG_Pullback(34-48%), OrderBlock(48%) → downgrade xuống 3★.
SETUP_4_HIGH_QUALITY_PATTERNS = {
    '369-Pinbar',           # WR 60%
    '369-Fakey',            # ~60%
    '3Inside',              # WR 56%
    'Engulfing',            # WR 54%
    'EveStar',              # WR 53%
    'Mau-M',                # WR 53%
    'VWAP_MeanRev',         # mean-reversion edge
}
# BỎ: | STRONG_REVERSAL_PATTERNS

# ============ CẤU HÌNH v8.0 ============
ENABLE_KNOWLEDGE_BRAIN = True

ENABLE_NEW_META_LABELER = False   # v5: enabled with None guard  # bat True de kich hoat meta-gate
KNOWLEDGE_BRAIN_VERBOSE = True
ENABLE_COLD_START_GATE = True
# v9.7 CRITICAL: stake cố định $1 → mỗi lệnh = rủi ro $1
# Quality 0.50-0.52 quá thấp — với payout 85% cần >= 0.60 thực để có edge.
# Samples < 50 = noise quá lớn, không tin được.
COLD_START_MAX_SAMPLES = 50       # tăng từ 10 → 50 (cần đủ mẫu)
COLD_START_QUALITY_FLOOR = 0.58   # tăng từ 0.50 → 0.58 (cần WR > 58%)
COLD_START_ACTIVE_QUALITY_FLOOR = 0.62   # tăng từ 0.52 → 0.62
COLD_START_MIN_SAMPLES_TO_TRADE = 50     # mới: chưa đủ 50 mẫu → skip
COLD_START_HARD_DISABLE = False
ENABLE_SHADOW_MODE = True
SHADOW_MAX_PER_PATTERN_PER_DAY = 30
SHADOW_CANDLE_STALE_GRACE_SECONDS = 5
SHADOW_ENABLED_PATTERNS = {
    "369-Pinbar",
    "Strat_22_BullCont", "Strat_22_BearCont",
    "Mau-M", "Marubozu", "Momentum", "Piercing",
    # Strat patterns
    "Strat_212_BullCont", "Strat_212_BearCont",
    "Strat_212_BullRev", "Strat_212_BearRev",
    "Strat_312_BullRev", "Strat_312_BearRev",
    "Strat_322_BullRev", "Strat_322_BearRev",
    "Strat_22_BullRev", "Strat_22_BearRev",
    "Strat_Rev13_Bull",
    "Strat_Rev122_Bull", "Strat_Rev122_Bear",
    "3R", "Tasuki", "BreakRetest", "Railway", "Engulfing", "Tweezer", "Star", "MornStar", "3Inside", "BeltHold",
    # v8.7.R11: 6 advanced patterns — THÊM VÀO ĐÂY
    "Tick8s_Golden", "LiquiditySweep", "Fakey", "3BarExhaustion",
    "ThreeLineStrike", "ThreeMethods", "InsideCluster", "FVG_Pullback", "OrderBlock", "CompressionBreakout", "TightBox_BreakRetest",
}

# ============ CẤU HÌNH v8.1 — NEW FILTERS + KB VETO ============
ENABLE_ZONE_SUBTYPE_AWARENESS = True
ENABLE_MTF_ZONE_ENTRY_FILTER = True
ENABLE_MINOR_ZONE_TREND_OVERRIDE = True
MINOR_ZONE_TREND_OVERRIDE_MIN_STARS = 3
ENABLE_M15_ZONE_SYSTEM = True
ENABLE_PA_CORRELATION_FILTER = True
ENABLE_PA_369_CONTEXT = True
PA_369_CONTEXT_NEAR_EDGE_PIPS = 2.0
PA_369_CONTEXT_MIN_SETUP_STARS = 3
ENABLE_M15_SEVERITY_BLOCK = True
ENABLE_KB_SOFT_VETO = False


M15_HIGH_SEVERITY_STARS_REQUIRED = 4

# ============ v8.2: PA CORRELATION GROUPS ============
PA_CORRELATION_GROUPS = [
    {'Star', 'MornStar'},
    {'Engulfing', '3Inside'},
    {'BeltHold', 'Marubozu', 'Momentum'},
    # Gộp tất cả các dạng râu dài / quét thanh khoản
    {'Tweezer', 'Pinbar', 'Railway', 'LiquiditySweep', '369-Pinbar', '369-Fakey'},
    # Gộp tất cả các dạng phá vỡ giả / nến con
    {'Fakey', 'InsideBar', 'InsideCluster'},
    {'2Rau', '3R'},
    {'Mau-M'},
    {'3Soldiers', 'ThreeMethods'},
    {'Tasuki'},
    {'ThreeLineStrike', '3BarExhaustion'},
]

# ============ v8.3: MOMENTUM + CONTINUATION CONFIG ============
ENABLE_MOMENTUM_FILTER = True
ENABLE_CONTINUATION_DOWNGRADE = True
ENABLE_COUNTERTREND_CONFIRMATION = True
COUNTERTREND_MIN_PA_CONFIRMATIONS = 2
ENABLE_Z60_COUNTERTREND_CONFIRMATION = True
# v9.7 CRITICAL: stake $1 → 50$ loss = 50 lệnh thua = thảm họa.
# Hạ xuống 8$ (8 lệnh thua/ngày) — vẫn đủ buffer nhưng bảo vệ vốn.
DAILY_LOSS_LIMIT = 8.0                  # $8/ngày = 8 lệnh thua
MAX_CONSECUTIVE_LOSSES = 3              # 3 lệnh thua liên tiếp → dừng
CONSECUTIVE_LOSS_PAUSE_SECONDS = 1800   # 30 phút nguội
NEW_REGIME_PENALTY = 0.40
NEW_PULLBACK_REGIME_PENALTY = 0.65
# ============ v8.8: SESSION-AWARE F2 VOLUME ============
# Vấn đề: IQ Option cung cấp tick volume (không phải real volume).
# Ở ASIA, tick volume thấp & ổn định → filter 1.2×SMA20 fail ~50% ngẫu nhiên,
# chặn setup chất lượng cao (xem log 11:47, 11:56 trong main.py run 2026-11-25).
#
# Giải pháp:
#   1. ASIA dùng threshold 1.0×SMA20 (không yêu cầu spike)
#   2. Bypass hoàn toàn nếu setup >= 3★ HOẶC >= 3 PA đồng thuận
#   3. Session khác giữ nguyên 1.2×SMA20
#
# Rollback: đặt ENABLE_SESSION_AWARE_VOLUME = False
ENABLE_SESSION_AWARE_VOLUME = True
ASIA_VOLUME_RELAX_RATIO = 1.0        # ASIA: cần >= 1.0× SMA20
ASIA_VOLUME_BYPASS_MIN_STARS = 3     # ASIA: setup >= 3★ → bypass
ASIA_VOLUME_BYPASS_MIN_PA = 3        # ASIA: >= 3 PA đồng thuận → bypass
DEFAULT_VOLUME_RATIO = 1.2           # Session khác giữ nguyên 1.2×
# ============ v8.9: TIERED RELAXATION (Tier 1) ============
# Tier 1: reset MetaBrain + nới KB nhẹ + nới M15 soft override.
# Rollback: đặt ENABLE_* = False.
ENABLE_METABRAIN_WR20_RESET = True
METABRAIN_WR20_RESET_THRESHOLD = 40.0    # reset nếu WR20 < 40%
METABRAIN_WR20_RESET_MIN_SAMPLES = 10

# KB soft veto (Tier 1B) — nới nhẹ
# Trước: 0.55 + 0.05 → veto khi posterior < 0.60
# Sau:   0.50 + 0.03 → veto khi posterior < 0.53
KB_SOFT_VETO_THRESHOLD = 0.50
KB_VETO_MARGIN = 0.03

# M15 soft override (Tier 1C) — nới nhẹ
# Trước: 0.80 → bypass chỉ khi regime_conf < 0.80
# Sau:   0.85 → bypass khi regime_conf < 0.85
M15_HIGH_SOFT_OVERRIDE_MAX_CONFIDENCE = 0.85
# ============ END v8.9 Tier 1 ============
# Continuation patterns: cần breakout context, không phải reversal thật
CONTINUATION_PATTERNS = {
    '3Soldiers', 'Marubozu', 'Momentum', 'Tasuki',
    'ThreeMethods', 'ThreeLineStrike'  # Thêm 2 mẫu tiếp diễn mới
} | STRAT_CONTINUATION_PATTERNS
# True reversal patterns: đảo chiều thật, có ý nghĩa tại zone
TRUE_REVERSAL_PATTERNS = {
    'Engulfing', 'MornStar', 'Star', 'Mau-M',
    '3Inside', 'Tweezer', 'BeltHold', 'BreakRetest', 'Pinbar', 'Railway',
    'LiquiditySweep', 'Fakey', '3BarExhaustion', 'AI_Alpha', 'Tick8s_Golden', 'M1_Candle_Flow', 'Micro_Flow', 'VWAP_MeanRev', 'Tick_Absorption', 'FVG_Pullback', 'OrderBlock', 'TightBox_BreakRetest' # Thêm 3 mẫu đảo chiều mới
    
} | STRAT_REVERSAL_PATTERNS

# v8.7 FIX: "Strong reversal THẬT" = strong pattern VÀ không phải continuation.
# 3Soldiers/Railway/Marubozu là pattern mạnh (weight 2) nhưng là continuation
# (đã bị CONTINUATION_DOWNGRADE -1★ nếu thiếu breakout context). Không thể
# vừa coi là continuation (downgrade) vừa coi là strong reversal (override).
STRONG_TRUE_REVERSAL_PATTERNS = (
    STRONG_REVERSAL_PATTERNS
    - CONTINUATION_PATTERNS
    - STRAT_REVERSAL_PATTERNS    # v8.9: Strat reversal không override F1
)
# Config (thêm vào block v8.1 config)
ENABLE_M15_HIGH_SOFT_OVERRIDE = True
M15_HIGH_SOFT_OVERRIDE_MIN_STARS = 4  # v8.7.R11: kept at 4; soft override relaxes confidence, not stars



# ============ LOGGING ============

# ============ 3. LOGGING & STREAM REDIRECTION ============
logging.getLogger("iqair").setLevel(logging.WARNING)
logging.getLogger("websocket").setLevel(logging.CRITICAL)
logging.getLogger("urllib3").setLevel(logging.CRITICAL)

LOG_FILE = os.path.join("logs", "bot_trading.log")
if not os.path.exists("logs"):
    os.makedirs("logs")
root_logger = logging.getLogger()
if not root_logger.handlers:
    logging.basicConfig(
        filename=LOG_FILE, level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s', encoding='utf-8',
    )


def log_msg(msg: str, level: str = "info") -> None:
    # v9.9 CRITICAL FIX: bọc try/except + watchdog touch
    # Bug cũ: không try/except → logging fail giữa scan → exception lan ra
    #         scan loop (không có try bên ngoài) → bot TREO vĩnh viễn
    # Bug cũ: không touch watchdog → HARD-WATCHDOG báo sai, không recovery
    try:
        _wt = globals().get("_watchdog_touch")
        if _wt is not None:
            try: _wt()
            except Exception: pass
        if sys.stdout is not None and not isinstance(sys.stdout, _LoggerStream):
            print(msg)
        if level == "warn":
            level = "warning"
        if level == "trade":
            logging.info(msg)
        else:
            getattr(logging, level, logging.info)(msg)
    except Exception:
        pass


# v13.0 EXHAUSTION TRAP GUARD
def _is_exhaustion_trap(candle, momentum, action, atr_pips):
    """6-signal scoring: no wick + oversold + extended + consecutive candles."""
    try:
        o = float(candle.get('open', 0)); h = float(candle.get('high', 0))
        l = float(candle.get('low', 0)); c = float(candle.get('close', 0))
    except (TypeError, ValueError):
        return False, 0, "invalid_candle"
    rng = h - l
    if rng <= 1e-9:
        return False, 0, "zero_range"
    lower_wick = min(o, c) - l
    upper_wick = h - max(o, c)
    try:
        rsi = float(momentum.get('rsi', 50)); stoch = float(momentum.get('stoch', 50))
        pos = float(momentum.get('pos', 0.5)); maD = float(momentum.get('maD', 0))
        cand = int(momentum.get('cand', 0))
    except (TypeError, ValueError, AttributeError):
        return False, 0, "invalid_momentum"
    signals = 0; parts = []
    action_lc = str(action).lower()
    if action_lc == 'put':
        if lower_wick / rng < 0.15: signals += 1; parts.append(f"no_wick({lower_wick/rng:.2f})")
        if pos < 0.30: signals += 1; parts.append(f"pos={pos:.2f}")
        if stoch < 25: signals += 1; parts.append(f"stoch={stoch:.0f}")
        if rsi < 45: signals += 1; parts.append(f"rsi={rsi:.0f}")
        if maD < -0.7: signals += 1; parts.append(f"maD={maD:.1f}")
        if cand <= -3: signals += 1; parts.append(f"cand={cand}")
    elif action_lc == 'call':
        if upper_wick / rng < 0.15: signals += 1; parts.append(f"no_wick({upper_wick/rng:.2f})")
        if pos > 0.70: signals += 1; parts.append(f"pos={pos:.2f}")
        if stoch > 75: signals += 1; parts.append(f"stoch={stoch:.0f}")
        if rsi > 55: signals += 1; parts.append(f"rsi={rsi:.0f}")
        if maD > 0.7: signals += 1; parts.append(f"maD={maD:.1f}")
        if cand >= 3: signals += 1; parts.append(f"cand={cand}")
    else:
        return False, 0, f"bad_action={action}"
    return signals >= 4, signals, " + ".join(parts) if parts else "none"




class _LoggerStream:
    def __init__(self, level: int) -> None:
        self.level = level
        self._buffer = ""
        self._lock = threading.Lock()

    def write(self, text: str) -> int:
        if not isinstance(text, str):
            raise TypeError("Log stream accepts text only.")
        with self._lock:
            self._buffer += text
            while "\n" in self._buffer:
                line, self._buffer = self._buffer.split("\n", 1)
                if line.strip():
                    logging.log(self.level, "%s", line.rstrip())
        return len(text)

    def flush(self) -> None:
        with self._lock:
            if self._buffer.strip():
                logging.log(self.level, "%s", self._buffer.rstrip())
            self._buffer = ""

    def isatty(self) -> bool:
        return False

    @property
    def encoding(self) -> str:
        return "utf-8"



# ══════════════════════════════════════════════════════════════════════
# [v9.7] MP-BRAIN LOAD — SAU _LoggerStream + log_msg
# ══════════════════════════════════════════════════════════════════════
try:
    import stumpy
    import numpy as np
    from trading.matrix_profile_brain import get_mp_brain
    
    # Warm-up MASS (compile 1 lần)
    print("[STUMPY] Warming up MASS...")
    _warmup_data = np.random.randn(1000).cumsum()
    _ = stumpy.mass(_warmup_data[-60:], _warmup_data)
    print("[STUMPY] Warm-up done")
    
    # Load MP-BRAIN
    _mp_brain = get_mp_brain()
    log_msg(f"🧬 [MP-BRAIN] Loaded: {_mp_brain.historical_close.shape[0]:,} nến")
except Exception as e:
    _mp_brain = None
    log_msg(f"⚠ [MP-BRAIN] Failed: {e}", "warning")




def _configure_windowed_logging() -> None:
    if sys.stdout is None:
        sys.stdout = _LoggerStream(logging.INFO)
    if sys.stderr is None:
        sys.stderr = _LoggerStream(logging.ERROR)

# ══════════════════════════════════════════════════════════════════════
# v9.9 CRITICAL — RESTORE NETWORK TIMEOUT + AUTO-RECOVERY
# P10 đã bị xóa → KHÔNG có timeout network → TREO KHI SCAN
# Bổ sung: _safe_net_call + HARD-EXIT watchdog
# ══════════════════════════════════════════════════════════════════════
from concurrent.futures import TimeoutError as _v99_FTimeout
_NET_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="v99-net")
_NET_POOL_LOCK = threading.Lock()
_NET_TIMEOUT_COUNT = {"n": 0}

def _safe_net_call(fn, *args, timeout_sec=15.0, default=None, name="net", **kwargs):
    """v9.9: Gọi network với HARD timeout — không treo main loop > timeout_sec."""
    global _NET_POOL
    try:
        with _NET_POOL_LOCK:
            if _NET_TIMEOUT_COUNT["n"] >= 3:
                try:
                    log_msg(f"♻️  [NET-POOL] {_NET_TIMEOUT_COUNT['n']} timeout → recreate pool", "warning")
                    _NET_POOL.shutdown(wait=False, cancel_futures=True)
                except Exception:
                    pass
                _NET_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="v99-net")
                _NET_TIMEOUT_COUNT["n"] = 0
        try:
            fut = _NET_POOL.submit(fn, *args, **kwargs)
        except Exception as e:
            try: log_msg(f"❌ [NET-SUBMIT] {name}: {e}", "warning")
            except Exception: pass
            return default
        try:
            result = fut.result(timeout=timeout_sec)
            with _NET_POOL_LOCK:
                _NET_TIMEOUT_COUNT["n"] = 0
            return result
        except _v99_FTimeout:
            with _NET_POOL_LOCK:
                _NET_TIMEOUT_COUNT["n"] += 1
            try: log_msg(f"⏱️  [NET-TIMEOUT] {name} > {timeout_sec:.0f}s → bỏ qua (count={_NET_TIMEOUT_COUNT['n']})", "warning")
            except Exception: pass
            return default
        except Exception as e:
            try: log_msg(f"❌ [NET-ERR] {name}: {type(e).__name__}: {e}", "warning")
            except Exception: pass
            return default
    except Exception as e:
        try: log_msg(f"❌ [NET-FATAL] {name}: {e}", "warning")
        except Exception: pass
        return default


# Wrap network functions
try:
    import core.data_fetcher as _v99_df
    import core.connection as _v99_cn
    _v99_orig_gc  = _v99_df.get_candles
    _v99_orig_gcr = _v99_df.get_candles_raw
    _v99_orig_iaa = _v99_cn.is_asset_available

    def _v99_gc(*a, **k):
        return _safe_net_call(_v99_orig_gc, *a, timeout_sec=10.0, name="get_candles", default=[], **k)
    def _v99_gcr(*a, **k):
        return _safe_net_call(_v99_orig_gcr, *a, timeout_sec=20.0, name="get_candles_raw", default=[], **k)
    def _v99_iaa(*a, **k):
        return _safe_net_call(_v99_orig_iaa, *a, timeout_sec=15.0, name="is_asset_available", default=False, **k)

    globals()["get_candles"] = _v99_gc
    globals()["get_candles_raw"] = _v99_gcr
    globals()["is_asset_available"] = _v99_iaa

    if "check_connect" in globals():
        _v99_orig_cc = globals()["check_connect"]
        def _v99_cc(*a, **k):
            return _safe_net_call(_v99_orig_cc, *a, timeout_sec=20.0, name="check_connect", default=False, **k)
        globals()["check_connect"] = _v99_cc

    log_msg("[v9.9] Network wrapped: get_candles(10s)/is_asset(15s)/check_connect(20s)", "trade")
except Exception as _v99e:
    try: log_msg(f"[v9.9] WARN net-wrap: {_v99e}", "warning")
    except Exception: pass


# HARD-EXIT-WATCHDOG — kill process nếu treo > 300s
def _v99_hard_exit_watchdog():
    threshold = 300.0
    while True:
        try:
            time.sleep(5)
            idle = time.monotonic() - _HANG_WATCHDOG_STATE["last_activity"]
            if idle > threshold:
                try:
                    log_msg(f"⚡🔄 [AUTO-RECOVERY] Treo {idle:.0f}s → tự khởi động lại tiến trình...", "warning")
                except Exception:
                    pass
                time.sleep(0.5)
                os._exit(0)
        except Exception:
            pass

try:
    threading.Thread(target=_v99_hard_exit_watchdog, daemon=True, name="HardExitWatchdog").start()
    log_msg("[v9.9] Hard-exit-watchdog armed (threshold=300s)", "trade")
except Exception:
    pass
# ══════════════════════════════════════════════════════════════════════



# ══════════════════════════════════════════════════════════════════════
# [v9.10 EXIT-INTERCEPT] — Bắt sys.exit / os._exit để biết AI KILL BOT
# Log cho thấy bot chết sau LICENSE heartbeat denied → cần biết call site
# ══════════════════════════════════════════════════════════════════════
import sys as _v910_sys
import os as _v910_os
import traceback as _v910_tb
import atexit as _v910_atexit

_v910_orig_sys_exit = _v910_sys.exit
_v910_orig_os_exit = _v910_os._exit
_v910_exit_called = {"flag": False}

def _v910_sys_exit(code=0):
    if _v910_exit_called["flag"]:
        return _v910_orig_sys_exit(code)
    _v910_exit_called["flag"] = True
    try:
        log_msg(f"⚠️ [EXIT-INTERCEPT] sys.exit({code}) called from:", "warning")
        for _line in _v910_tb.format_stack()[-20:]:
            log_msg(_line.rstrip(), "warning")
    except Exception:
        pass
    return _v910_orig_sys_exit(code)

def _v910_os_exit(code=0):
    try:
        log_msg(f"💀 [EXIT-INTERCEPT] os._exit({code}) called from:", "critical")
        for _line in _v910_tb.format_stack()[-20:]:
            log_msg(_line.rstrip(), "critical")
        try:
            logging.shutdown()
        except Exception:
            pass
        time.sleep(1.0)
    except Exception:
        pass
    return _v910_orig_os_exit(code)

_v910_sys.exit = _v910_sys_exit
_v910_os._exit = _v910_os_exit

@_v910_atexit.register
def _v910_on_exit():
    try:
        log_msg("⚠️ [ATEXIT] Process exiting — stack:", "warning")
        for _line in _v910_tb.format_stack()[-20:]:
            log_msg(_line.rstrip(), "warning")
        try:
            logging.shutdown()
        except Exception:
            pass
    except Exception:
        pass

try:
    log_msg("[v9.10] Exit interceptor + atexit logger armed", "trade")
except Exception:
    pass
# ══════════════════════════════════════════════════════════════════════

N8N_SIGNAL_WEBHOOK_URL = "http://127.0.0.1:5678/webhook/europilot-signal"

def _send_n8n_signal_async(payload: dict) -> None:
    if not N8N_SIGNAL_WEBHOOK_URL:
        return
    def _worker():
        try:
            import urllib.request as _ur
            req = _ur.Request(
                N8N_SIGNAL_WEBHOOK_URL,
                data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with _ur.urlopen(req, timeout=4):
                pass
        except Exception as _wh_err:
            logging.debug(f"[N8N-WEBHOOK] Failed: {_wh_err}")
    threading.Thread(target=_worker, daemon=True, name="N8nSignalSender").start()

# ============ HELPERS ============
# ============ 4. ZONE, PATTERN & SETUP SCORING HELPERS ============
def _is_edge_label(label):
    """True nếu label là edge zone (z30 hoặc z90)."""
    if label is None:
        return False
    lower = str(label).lower()
    return 'z30' in lower or 'z90' in lower


def _is_middle_label(label):
    """True nếu label là middle zone (z60)."""
    if label is None:
        return False
    return 'z60' in str(label).lower()


def _count_independent_pa(pa_names):
    if not pa_names:
        return 0
    remaining = set(pa_names)
    groups_found = 0
    for group in PA_CORRELATION_GROUPS:
        if remaining & group:
            groups_found += 1
            remaining -= group
    groups_found += len(remaining)
    return groups_found


def _sum_independent_vote_weights(weighted_signals):
    standalone_total = 0.0
    grouped_weights = {}
    for signal, weight in weighted_signals:
        name, _direction, source = signal
        if source != 'PA' or name == 'BreakRetest':
            standalone_total += weight
            continue

        group_index = next(
            (index for index, group in enumerate(PA_CORRELATION_GROUPS) if name in group),
            None,
        )
        key = ('group', group_index) if group_index is not None else ('pattern', name)
        grouped_weights[key] = max(grouped_weights.get(key, 0.0), weight)

    return standalone_total + sum(grouped_weights.values())


def _is_edge_zone(touched_zones):
    for lbl, _ltype, _zval in touched_zones:
        if _is_edge_label(lbl):
            return True
    return False


def _get_m15_severity(trend, sideways, t15, s15, action):
    if t15 == 0 or s15:
        return 'none'
    if (t15 == 1 and action == 'put') or (t15 == -1 and action == 'call'):
        return 'high'
    return 'none'


def _has_setup_4_quality_pattern(pattern_names):
    return any(name in SETUP_4_HIGH_QUALITY_PATTERNS for name in pattern_names)


def _should_downgrade_setup_4(setup_stars, pattern_names):
    return (
        ENABLE_SETUP_4_QUALITY_GATE
        and setup_stars == 4
        and not _has_setup_4_quality_pattern(pattern_names)
    )


def _get_swing_retest_action(market_structure, m5_trend):
    if not ENABLE_SWING_RETEST_CONFIRMATION:
        return None
    m1_structure = market_structure.get("M1", {})
    structure_event = m1_structure.get("structure_event")
    if structure_event == "BULLISH_BOS_RETEST" and m5_trend in (0, 1):
        return "call"
    if structure_event == "BEARISH_BOS_RETEST" and m5_trend in (0, -1):
        return "put"
    return None
def _get_m1_flip_override(market_structure, consensus_action):
    """v8.9: M1 BOS_RETEST = trend flip confirmation.

    M5 EMA20 lag ~100 phút → không kịp flip khi M1 bounce.
    M1 BOS + RETEST là xác nhận đủ mạnh để bypass counter-M5 gate.

    Khác với _get_swing_retest_action (dùng cho alignment voting tại line 3865):
    hàm này CHỈ dùng để bypass COUNTERTREND gate.
    """
    if not ENABLE_SWING_RETEST_CONFIRMATION:
        return False
    m1_structure = market_structure.get("M1", {})
    structure_event = m1_structure.get("structure_event")
    if structure_event == "BULLISH_BOS_RETEST" and consensus_action == "call":
        return True
    if structure_event == "BEARISH_BOS_RETEST" and consensus_action == "put":
        return True
    return False
def _get_m5_structure_flip_override(
    market_structure,
    consensus_action,
    setup_stars,
    min_stars=3,
):
    """v8.9.2: M5 EMA20 lag ~100 phút. Khi M5 structure flip (CHoCH_RETEST/BOS_RETEST)
    ngược EMA-based trend nhưng CÙNG CHIỀU signal → structure đã xác nhận đảo chiều
    trước EMA. Bypass counter-M5 gate.

    Khác với _get_m1_flip_override (dùng M1 structure):
      - Đây dùng M5 structure → tín hiệu leading ở khung M5
      - Yêu cầu setup_stars >= 3 để tránh bypass từ setup yếu

    Trả về (bypass: bool, reason: str). Fail-safe False.
    """
    if not isinstance(market_structure, dict):
        return False, ""

    m5_struct = market_structure.get("M5") or {}
    if not isinstance(m5_struct, dict):
        return False, ""

    event = str(m5_struct.get("structure_event") or "").upper()
    action = str(consensus_action or "").strip().lower()

    # Chỉ chấp nhận RETEST variants (CHoCH_RETEST / BOS_RETEST) — full confirmation.
    # Bỏ qua CHoCH/BOS thuần (chưa retest) → quá sớm, dễ false positive.
    if "RETEST" not in event:
        return False, ""

    try:
        stars = int(setup_stars)
    except (TypeError, ValueError):
        return False, ""

    if stars < min_stars:
        return False, ""

    if action == "put" and "BEARISH" in event:
        return True, f"m5_structure_flip({event},{stars}*)"

    if action == "call" and "BULLISH" in event:
        return True, f"m5_structure_flip({event},{stars}*)"

    return False, ""
def _is_shadow_market_available(asset_status, weekend_observation, asset_check_enabled):
    return not weekend_observation and (
        not asset_check_enabled or asset_status == "OPEN"
    )


def _extract_fresh_shadow_price(candles, now=None):
    if not isinstance(candles, list) or not candles:
        return None
    candle = candles[-1]
    if not isinstance(candle, dict):
        return None
    try:
        price = float(candle["close"])
        candle_timestamp = float(candle["from"])
        observed_at = time.time() if now is None else float(now)
    except (KeyError, TypeError, ValueError, OverflowError):
        return None

    age = observed_at - candle_timestamp
    if (
        not math.isfinite(price)
        or price <= 0
        or not math.isfinite(candle_timestamp)
        or not math.isfinite(observed_at)
        or age < -SHADOW_CANDLE_STALE_GRACE_SECONDS
        or age > CANDLE_TIME + SHADOW_CANDLE_STALE_GRACE_SECONDS
    ):
        return None
    return price


def _get_learning_blacklist(report, min_samples):
    blacklist = {}
    entries = report.get('blacklist', [])
    if not isinstance(entries, list):
        logging.warning("[LEARNING-FILTER] 'blacklist' is not a list; skipping")
        return blacklist

    skipped = 0
    for item in entries:
        if not isinstance(item, dict):
            skipped += 1
            continue
        pattern = item.get('pattern')
        sample_count = item.get('n')
        win_rate = item.get('wr')
        if (
            not isinstance(pattern, str)
            or not pattern.strip()
            or isinstance(sample_count, bool)
            or not isinstance(sample_count, int)
            or isinstance(win_rate, bool)
            or not isinstance(win_rate, (int, float))
            or not math.isfinite(win_rate)
            or not 0 <= win_rate <= 1
        ):
            skipped += 1
            continue
        if sample_count >= min_samples:
            blacklist[pattern] = {'n': sample_count, 'wr': float(win_rate)}
    if skipped:
        logging.warning(
            f"[LEARNING-FILTER] skipped {skipped} invalid blacklist entries"
        )
    return blacklist


def _get_learning_report_path():
    bundle_dir = getattr(sys, "_MEIPASS", None)
    return Path(bundle_dir or Path.cwd()) / "learning_report.json"


def _build_trade_pattern_tag(agreeing_names, zone_bonus=False):
    _dedup = []
    _names_set = set(agreeing_names or [])
    for name in (agreeing_names or []):
        if name == "EveStar" and "EveningStar" in _names_set:
            continue
        if name == "Star" and "MornStar" in _names_set:
            continue
        lbl = "M-Pattern" if name == "Mau-M" else name
        if lbl not in _dedup:
            _dedup.append(lbl)
    pattern_tag = "+".join(_dedup)
    if zone_bonus:
        pattern_tag += "+Z"
    return pattern_tag


def _should_block_m1_sideways(mode, blocked_layer):
    if mode not in ("log", "block_2", "block_all"):
        raise ValueError(f"Invalid M1_SIDEWAYS_MODE: {mode!r}")
    return mode == "block_all" or (
        mode == "block_2" and blocked_layer in ("swing", "consolidation")
    )


def _score_setup_legacy(pa_effective_count, is_369_present, zone_stars, has_br):
    pa_score = PA_SCALE.get(min(pa_effective_count, 3), 0)
    pa369_score = int(
        is_369_present and (pa_effective_count >= 1 or zone_stars >= 1)
    )
    setup_stars = min(pa_score + pa369_score + zone_stars, 4)

    if has_br:
        setup_stars = max(setup_stars, 3)
        setup_reason = f"BreakRetest (minimum 3*; scored {setup_stars}*)"
    else:
        parts = []
        if pa_effective_count:
            parts.append(f"PAx{pa_effective_count}={pa_score}*")
        if is_369_present:
            parts.append("369")
        if zone_stars:
            parts.append(f"zone{zone_stars}*")
        setup_reason = " + ".join(parts) if parts else "no signal"
    return setup_stars, setup_reason

def _score_setup(pa_effective_count_or_names, is_369_present, zone_stars, has_br):
    """v4.0 WRAPPER: 
    - Nếu arg1 là list/set → dùng PA_WEIGHT (v2)
    - Nếu arg1 là int → dùng PA_SCALE (legacy, backward compat)
    """
    if isinstance(pa_effective_count_or_names, (list, tuple, set)):
        return _score_setup_v2(
            list(pa_effective_count_or_names),
            is_369_present, zone_stars, has_br,
        )
    return _score_setup_legacy(
        pa_effective_count_or_names,
        is_369_present, zone_stars, has_br,
    )





_INTRADAY_STYLE_STATS = {"reversal": list((2.0, 2.0)), "breakout": list((2.0, 2.0))}

def _update_intraday_personality(style: str, is_win: bool):
    rec = _INTRADAY_STYLE_STATS.get(style)
    if rec is not None:
        rec[0 if is_win else 1] += 1
        if rec[0] + rec[1] > 24:
            rec[0] = max(1.0, rec[0] * 0.7)
            rec[1] = max(1.0, rec[1] * 0.7)

def _get_intraday_style_bias() -> tuple[str, float]:
    rev_wr = _INTRADAY_STYLE_STATS["reversal"][0] / sum(_INTRADAY_STYLE_STATS["reversal"])
    brk_wr = _INTRADAY_STYLE_STATS["breakout"][0] / sum(_INTRADAY_STYLE_STATS["breakout"])
    if rev_wr >= 0.62 and rev_wr - brk_wr >= 0.12:
        return "REVERSAL_DAY", rev_wr
    if brk_wr >= 0.62 and brk_wr - rev_wr >= 0.12:
        return "BREAKOUT_DAY", brk_wr
    return "BALANCED", max(rev_wr, brk_wr)



def _evaluate_asia_session_channel(df_m1, zone_dict, tick_8s_dict, pip_size=0.0001):
    """Mô-đun ASIA-SESSION-CHANNEL: Chuyên bắt bật biên & quét thanh khoản trong phiên Á
    (chạy song song TICK-8S: không đòi hỏi Tick Surge, chỉ cần Tick không đẩy ngược chiều)."""
    if df_m1 is None or len(df_m1) < 28:
        return None
    try:
        last_c = df_m1.iloc[-1]
        o, h, l, c = float(last_c["open"]), float(last_c["high"]), float(last_c["low"]), float(last_c["close"])
        rng = max(h - l, 1e-9)
        body = abs(c - o)
        if body < 0.18 * pip_size:
            return {"direction": None, "watch": f"Thân nến mỏng ({body/pip_size:.2f}p) | Kênh25=[{df_m1.iloc[-26:-1]['low'].min():.5f}..{df_m1.iloc[-26:-1]['high'].max():.5f}]"}

        lw_ratio = (min(o, c) - l) / rng
        uw_ratio = (h - max(o, c)) / rng

        # 1. Đỉnh/Đáy kênh 25 nến trước đó + Bollinger Bands (20, 1.9)
        prev25 = df_m1.iloc[-26:-1]
        ch_high = float(prev25["high"].max())
        ch_low = float(prev25["low"].min())

        c20 = df_m1["close"].astype(float).tail(20)
        bb_mid = float(c20.mean())
        bb_std = float(c20.std(ddof=0))
        bb_up = bb_mid + 1.9 * bb_std
        bb_dn = bb_mid - 1.9 * bb_std

        # 2. RSI(7) nhanh chuyên trị biên độ hẹp phiên Á
        closes = df_m1["close"].to_numpy(dtype=float)
        d7 = closes[-7:] - closes[-8:-1]
        g7 = float(d7[d7 > 0].sum()) / 7.0
        lo7 = float(-d7[d7 < 0].sum()) / 7.0
        rsi7 = 100.0 if lo7 < 1e-9 else 100.0 - 100.0 / (1.0 + g7 / lo7)

        # 3. Kiểm tra xung lực 8s (chỉ cần không đẩy ngược & không fade)
        t_avail = isinstance(tick_8s_dict, dict) and tick_8s_dict.get("available")
        t_fade = bool(tick_8s_dict.get("is_fading", False)) if t_avail else False
        if t_fade:
            return None

        # Tín hiệu CALL: Quét đáy kênh / chạm BB dưới + rút chân >= 35% + nến xanh + RSI7 <= 34
        if c > o and (l <= ch_low + 0.3 * pip_size or l <= bb_dn + 0.2 * pip_size) and lw_ratio >= 0.28 and rsi7 <= 40.0:
            return {
                "direction": "call",
                "pattern": "LiquiditySweep",
                "reason": f"Quét đáy kênh/BB (L={l:.5f}<=min({ch_low:.5f},{bb_dn:.5f}), lw={lw_ratio:.0%}, RSI7={rsi7:.1f})"
            }

        # Tín hiệu PUT: Quét đỉnh kênh / chạm BB trên + râu trên >= 35% + nến đỏ + RSI7 >= 66
        if c < o and (h >= ch_high - 0.3 * pip_size or h >= bb_up - 0.2 * pip_size) and uw_ratio >= 0.28 and rsi7 >= 60.0:
            return {
                "direction": "put",
                "pattern": "LiquiditySweep",
                "reason": f"Quét đỉnh kênh/BB (H={h:.5f}>=max({ch_high:.5f},{bb_up:.5f}), uw={uw_ratio:.0%}, RSI7={rsi7:.1f})"
            }

        return {"direction": None, "watch": f"Kênh25=[{ch_low:.5f}..{ch_high:.5f}] | BB=[{bb_dn:.5f}..{bb_up:.5f}] | RSI7={rsi7:.1f}"}
    except Exception:
        return None

_REGIME_PLAYBOOK_CACHE = {"data": None}

def _evaluate_regime_playbook(regime: str, session: str, agreeing_names: list, flow_sig: dict | None):
    """Phân loại tín hiệu hiện tại thuộc nhóm CHỦ LỰC (Primary) hay DỰ PHÒNG (Backup) của thị trường."""
    try:
        if _REGIME_PLAYBOOK_CACHE["data"] is None:
            pb_f = Path("logs/regime_playbook.json")
            if pb_f.exists():
                _REGIME_PLAYBOOK_CACHE["data"] = json.loads(pb_f.read_text(encoding="utf-8"))
        pb = _REGIME_PLAYBOOK_CACHE.get("data") or {}
        regs = pb.get("regimes") or {}

        # Chọn bộ Playbook phù hợp nhất
        bucket_key = "RANGE_AND_ASIA"
        if regime in ("STRONG_TREND_UP", "STRONG_TREND_DOWN") and session not in ("ASIA", "LATE_NY"):
            bucket_key = "STRONG_TREND"
        elif regime in ("PULLBACK_UP", "PULLBACK_DOWN"):
            bucket_key = "PULLBACK"

        spec = regs.get(bucket_key) or {}
        prim_pa = set(spec.get("primary_pa") or [])
        back_pa = set(spec.get("backup_pa") or [])
        prim_flow = tuple(spec.get("primary_flow_prefix") or ())

        names = set(agreeing_names or [])
        has_primary = bool(names & prim_pa)
        only_backup = bool(names) and not has_primary and names.issubset(back_pa | {"BreakRetest"})

        flow_pid = str((flow_sig or {}).get("pattern_id", "")).upper()
        flow_primary = bool(flow_pid and any(flow_pid.startswith(px) for px in prim_flow))

        return {
            "bucket": bucket_key,
            "has_primary": has_primary,
            "only_backup": only_backup,
            "flow_primary": flow_primary,
        }
    except Exception:
        return {"bucket": "DEFAULT", "has_primary": True, "only_backup": False, "flow_primary": True}

_GOLDEN_OB_FILE = Path("logs/golden_flow_obs.json")
# v9.3 FIX: cache file read theo mtime — tránh đọc/parse JSON mỗi scan
_GOLDEN_OB_CACHE = {"mtime": 0.0, "data": []}

def _record_and_match_golden_ob(df_m1, current_price: float, tick_8s_early: dict, cand_dir: str, pip_size: float = 0.0001):
    """Tự động đúc vùng Flow OB mới từ nến có xung lực vàng TICK-8S-GOLDEN và bắt nhịp hồi test lại vùng đó."""
    try:
        try:
            _mt = _GOLDEN_OB_FILE.stat().st_mtime if _GOLDEN_OB_FILE.exists() else 0.0
        except Exception:
            _mt = 0.0
        if _mt != _GOLDEN_OB_CACHE["mtime"]:
            _obs_loaded = []
            if _GOLDEN_OB_FILE.exists():
                try:
                    _obs_loaded = json.loads(_GOLDEN_OB_FILE.read_text(encoding="utf-8"))
                except Exception:
                    _obs_loaded = []
            if not isinstance(_obs_loaded, list):
                _obs_loaded = []
            _GOLDEN_OB_CACHE["data"] = _obs_loaded
            _GOLDEN_OB_CACHE["mtime"] = _mt
        obs = list(_GOLDEN_OB_CACHE["data"])

        last_c = df_m1.iloc[-1]
        now_ts = float(last_c.get("from", time.time())) if "from" in df_m1.columns else time.time()
        o, h, l, c = float(last_c["open"]), float(last_c["high"]), float(last_c["low"]), float(last_c["close"])

        # Lọc các vùng GOLDEN_OB còn hiệu lực trong 45 phút (2700s)
        obs = [x for x in obs if (now_ts - float(x.get("ts", 0))) <= 2700 and float(x.get("ts", 0)) <= now_ts]

        # A. Kiểm tra xem giá hiện tại có đang hồi về chạm & bật lại từ một GOLDEN_OB đã đúc trước đó không
        matched_sig = None
        for item in reversed(obs):
            if now_ts - float(item.get("ts", 0)) < 120:
                continue  # Bỏ qua nến vừa mới tạo
            z_low, z_high = float(item["low"]), float(item["high"])
            z_dir = item["direction"]
            if z_dir == "call" and l <= z_high + 0.15 * pip_size and c >= z_low and c > o:
                matched_sig = {
                    "pattern_id": item["id"],
                    "direction": "call",
                    "strength": 0.88,
                    "is_live": True,
                    "reason": f"Chạm bật vùng dòng tiền vàng {item['id']} [{z_low:.5f}..{z_high:.5f}]",
                }
                break
            elif z_dir == "put" and h >= z_low - 0.15 * pip_size and c <= z_high and c < o:
                matched_sig = {
                    "pattern_id": item["id"],
                    "direction": "put",
                    "strength": 0.88,
                    "is_live": True,
                    "reason": f"Chạm bật vùng dòng tiền vàng {item['id']} [{z_low:.5f}..{z_high:.5f}]",
                }
                break

        # B. Nếu nến hiện tại đạt TICK-8S-GOLDEN -> tự động đúc thêm 1 vùng GOLDEN_OB mới
        created_id = None
        if isinstance(tick_8s_early, dict) and tick_8s_early.get("available"):
            p_8 = float(tick_8s_early.get("aligned_push_pips", 0.0) or 0.0)
            v_8 = float(tick_8s_early.get("velocity_ratio", 0.0) or 0.0)
            r_8 = float(tick_8s_early.get("close_rejection_pips", 0.0) or 0.0)
            if p_8 >= 0.30 and v_8 >= 0.85 and r_8 <= 0.05 and cand_dir in ("call", "put"):
                if not any(abs(float(x.get("ts", 0)) - now_ts) < 60 for x in obs):
                    created_id = f"GOLDEN_OB_{cand_dir.upper()}_{int(now_ts) % 10000}"
                    obs.append({
                        "id": created_id,
                        "direction": cand_dir,
                        "low": round(l, 6),
                        "high": round(h, 6),
                        "ts": now_ts,
                        "push": round(p_8, 2),
                    })
                    obs = obs[-20:]
                    _GOLDEN_OB_FILE.parent.mkdir(parents=True, exist_ok=True)
                    _GOLDEN_OB_FILE.write_text(json.dumps(obs, indent=2, ensure_ascii=False), encoding="utf-8")

        return matched_sig, created_id
    except Exception:
        return None, None

# ============ EARLY CONTEXT RADAR (BỨC TRANH TOÀN CẢNH SỚM) ============
_RADAR_PRE_ARMED = {"ts": 0.0, "plan": None}



def _select_dynamic_expiry_minutes(
    agreeing_names: list,
    tick_info: dict | None,
    radar_stance: str | None,
    base_expiry: int = 1,
) -> tuple[int, str]:
    """Thực chiến chứng minh 1m đạt WR 62.5% (+1.20$) vs 2m chỉ 43.8% (-3.12$) -> luôn đi 1m ở điều kiện chuẩn."""
    push = float(tick_info.get("aligned_push_pips", 0.0) or 0.0) if isinstance(tick_info, dict) and tick_info.get("available") else 0.0
    return base_expiry, f"Standard-1m-Edge (WR=62.5%, push={push:+.2f}p) -> {base_expiry}m"


def _compute_smart_sizing_mult(
    unified_score: float,
    mp_win_prob: float,
    setup_stars: int,
    has_elite: bool,
    radar_aligned: bool,
) -> tuple[float, str]:
    """Quản lý vốn động (Smart Sizing) chuẩn theo trần gói License (tối đa 1.00x = base_unit)."""
    try:
        u = float(unified_score or 0.5)
        mp = float(mp_win_prob or 0.5)
        st = int(setup_stars or 0)

        # Tier 1: Siêu hội tụ -> 100% trần gói License
        if u >= 0.58 and mp >= 0.58 and (st >= 4 or has_elite or radar_aligned):
            return 1.00, f"MAX-LICENSE-100% (4B={u:.1%}, MP={mp:.1%}, {st}★)"

        # Tier 3: Thăm dò / Trung bình -> 50% trần gói License
        if u < 0.53 or mp < 0.50 or st < 3:
            return 0.50, f"CAUTIOUS-50% (4B={u:.1%}, MP={mp:.1%}, {st}★)"

        # Tier 2: Tiêu chuẩn -> 75% trần gói License
        return 0.75, f"STANDARD-75% (4B={u:.1%}, MP={mp:.1%}, {st}★)"
    except Exception:
        return 1.00, "STANDARD-FALLBACK"


def _build_early_market_narrative(df_m1, zone_dict, atr_params, session, regime, flow_sig=None, zm=None, df_m5_c=None, df_m15_c=None):
    """Radar v2.0: Phân tích Forming M15/M5 (thân + râu từ chối) + Dư địa tới cản 30/90
    -> Đề xuất chiến thuật + Điều chỉnh Sao (star_delta) & Điểm hợp nhất (score_delta)."""
    try:
        last_c = df_m1.iloc[-1]
        px = float(last_c["close"])
        c_from = float(last_c.get("from", time.time()))
        atr_p = max(float(atr_params.get("atr_pips", 1.0)), 0.1)

        # 1. Dữ liệu M5 & M15 đang hình thành (cả thân lẫn râu)
        m5_slice = df_m1[df_m1["from"] >= (c_from - (c_from % 300.0))] if "from" in df_m1.columns else df_m1.iloc[-3:]
        m15_slice = df_m1[df_m1["from"] >= (c_from - (c_from % 900.0))] if "from" in df_m1.columns else df_m1.iloc[-8:]

        m5_o = float(m5_slice.iloc[0]["open"]) if len(m5_slice) else px
        m5_h = float(m5_slice["high"].max()) if len(m5_slice) else px
        m5_l = float(m5_slice["low"].min()) if len(m5_slice) else px
        m5_rng = max(m5_h - m5_l, 1e-9)
        m5_move = (px - m5_o) / PIP_SIZE
        m5_uw_ratio = (m5_h - max(m5_o, px)) / m5_rng
        m5_lw_ratio = (min(m5_o, px) - m5_l) / m5_rng
        # Kiểm tra chuỗi nến M5 đã đóng (ví dụ 3-4 nến đỏ liên tiếp) để tránh 1-2 nến M1 hồi nhẹ làm sai lệch xu hướng M5
        m5_closed_streak = 0
        if df_m5_c is not None and len(df_m5_c) >= 4:
            for k in range(-1, -5, -1):
                r_m5 = df_m5_c.iloc[k]
                d_m5 = 1 if float(r_m5["close"]) > float(r_m5["open"]) else (-1 if float(r_m5["close"]) < float(r_m5["open"]) else 0)
                if m5_closed_streak == 0:
                    m5_closed_streak = d_m5
                elif d_m5 == m5_closed_streak and d_m5 != 0:
                    m5_closed_streak += d_m5
                else:
                    break

        if m5_closed_streak <= -2 and m5_move < 1.2:
            m5_live_dir = "GIAM"
        elif m5_closed_streak >= 2 and m5_move > -1.2:
            m5_live_dir = "TANG"
        else:
            m5_live_dir = "TANG" if m5_move > 0.35 else ("GIAM" if m5_move < -0.35 else "NEN")

        m15_o = float(m15_slice.iloc[0]["open"]) if len(m15_slice) else px
        m15_h = float(m15_slice["high"].max()) if len(m15_slice) else px
        m15_l = float(m15_slice["low"].min()) if len(m15_slice) else px
        m15_rng = max(m15_h - m15_l, 1e-9)
        m15_move = (px - m15_o) / PIP_SIZE
        m15_uw_ratio = (m15_h - max(m15_o, px)) / m15_rng
        m15_lw_ratio = (min(m15_o, px) - m15_l) / m15_rng

        m15_closed_dir = 0
        if df_m15_c is not None and len(df_m15_c) >= 2:
            r_15 = df_m15_c.iloc[-1]
            m15_closed_dir = 1 if float(r_15["close"]) > float(r_15["open"]) else (-1 if float(r_15["close"]) < float(r_15["open"]) else 0)

        if m15_closed_dir == -1 and m15_move < 1.8:
            m15_live_dir = "GIAM"
        elif m15_closed_dir == 1 and m15_move > -1.8:
            m15_live_dir = "TANG"
        else:
            m15_live_dir = "TANG" if m15_move > 0.50 else ("GIAM" if m15_move < -0.50 else "NEN")

        # 2. EMA20 vs EMA50
        # v9.3 FIX: dùng tail giới hạn — tránh tính EMA trên toàn df dài (chậm)
        ema20 = float(df_m1["close"].tail(200).ewm(span=20, adjust=False).mean().iloc[-1])
        ema50 = float(df_m1["close"].tail(300).ewm(span=50, adjust=False).mean().iloc[-1])
        ema_bias = "BULL" if (px > ema20 > ema50) else ("BEAR" if (px < ema20 < ema50) else "MIX")

        # 3. Tọa độ Zone 30/60/90 & Dư địa chạy (Headroom)
        nlbl = str((zone_dict or {}).get("nearest_label") or "?")
        nval = float((zone_dict or {}).get("nearest") or px)
        ndist = abs(px - nval) / PIP_SIZE
        at_edge = any(("30" in str(l) or "90" in str(l)) for l, _, _ in (zone_dict or {}).get("touched_zones", []))

        # Tính khoảng cách tới biên z30/z90 phía trước mặt
        headroom_up = 99.0
        headroom_dn = 99.0
        for z_val, z_lbl, _, _ in (zm.get_grid(px) if zm is not None else []):
            if "30" in z_lbl or "90" in z_lbl:
                if z_val > px + 0.00001:
                    headroom_up = min(headroom_up, (z_val - px) / PIP_SIZE)
                elif z_val < px - 0.00001:
                    headroom_dn = min(headroom_dn, (px - z_val) / PIP_SIZE)

        # 4. Đánh giá chiến thuật đa chiều
        # (A) Rút râu từ chối mạnh trên M5/M15 tại biên cản -> Đảo chiều
        if (at_edge or headroom_dn <= 0.8) and (m5_lw_ratio >= 0.42 or m15_lw_ratio >= 0.40):
            stance = "DAO_CHIEU_BIEN"
            fav_dir = "call"
            plan = f"Rut rau day tai {nlbl} (M5_lw={m5_lw_ratio:.0%}, M15_lw={m15_lw_ratio:.0%}) -> Uu tien BAT HOI CALL (+1★)"
        elif (at_edge or headroom_up <= 0.8) and (m5_uw_ratio >= 0.42 or m15_uw_ratio >= 0.40):
            stance = "DAO_CHIEU_BIEN"
            fav_dir = "put"
            plan = f"Rut rau dinh tai {nlbl} (M5_uw={m5_uw_ratio:.0%}, M15_uw={m15_uw_ratio:.0%}) -> Uu tien BAT HOI PUT (+1★)"
        # (B) Chạy căng biên độ M15 chạm biên z30/z90 (ndist <= 0.8p) -> Đảo chiều
        elif at_edge and ndist <= 0.8 and ("30" in nlbl or "90" in nlbl) and abs(m15_move) > atr_p * 1.6:
            stance = "DAO_CHIEU_BIEN"
            fav_dir = "call" if m15_move < 0 else "put"
            plan = f"M15 chay cang ({m15_move:+.1f}p) cham {nlbl} -> Uu tien BAT HOI {fav_dir.upper()} (+1★)"
        # (C) Thuận sóng M5 + M15 + EMA VÀ còn đủ dư địa (>= 1.1p) chưa đụng cản
        elif ema_bias == "BULL" and m5_live_dir == "TANG" and m15_live_dir == "TANG" and m15_closed_dir != -1 and m5_closed_streak >= 0 and m15_move > 0.20 and m5_move > 0.20 and headroom_up >= 1.2:
            stance = "THUAN_SONG_CALL"
            fav_dir = "call"
            plan = f"Thuan song CALL (M5={m5_move:+.1f}p, M15={m15_move:+.1f}p, du dia={headroom_up:.1f}p) -> Uu tien TIEP DIEN (+1★)"
        elif ema_bias == "BEAR" and m5_live_dir == "GIAM" and m15_live_dir == "GIAM" and m15_closed_dir != 1 and m5_closed_streak <= 0 and m15_move < -0.20 and m5_move < -0.20 and headroom_dn >= 1.2:
            stance = "THUAN_SONG_PUT"
            fav_dir = "put"
            plan = f"Thuan song PUT (M5={m5_move:+.1f}p, M15={m15_move:+.1f}p, du dia={headroom_dn:.1f}p) -> Uu tien TIEP DIEN (+1★)"
        # (D) Lình xình vùng nhiễu z60
        elif "z60" in nlbl and ndist <= 0.8 and ema_bias == "MIX":
            stance = "NHIEU_TRUC_60"
            fav_dir = None
            plan = f"Nhiễu quanh truc z60 ({ndist:.1f}p), EMA ngang -> Yeu cau 4★ moi vao lenh"
        else:
            stance = "QUAN_SAT_CONG_HUONG"
            fav_dir = None
            plan = f"Vung {nlbl} ({ndist:.1f}p), M5={m5_live_dir}, M15={m15_live_dir}, du dia U/D={headroom_up:.1f}/{headroom_dn:.1f}p"

        if isinstance(flow_sig, dict) and flow_sig.get("pattern_id"):
            plan += f" | Flow: {flow_sig['pattern_id']}({str(flow_sig.get('direction','')).upper()})"

        return {
            "stance": stance,
            "fav_dir": fav_dir,
            "plan": plan,
            "m5_live": m5_live_dir,
            "m15_live": m15_live_dir,
            "ema_bias": ema_bias,
        }
    except Exception as _re:
        return {"stance": "UNKNOWN", "fav_dir": None, "plan": f"Radar err: {_re}"}

def _analyze_forming_m5_and_z_cross(df_m1, zone_dict, action, pip_size=0.0001):
    """Phân tích cây nến M5 đang hình thành + kiểm tra bẫy hồi sau khi M1 vừa vượt z30/z60/z90."""
    if df_m1 is None or len(df_m1) < 5 or "from" not in df_m1.columns:
        return True, "forming_m5_na"
    try:
        last_c = df_m1.iloc[-1]
        c_from = float(last_c["from"])
        m5_start = c_from - (c_from % 300.0)
        m5_slice = df_m1[df_m1["from"] >= m5_start]
        if len(m5_slice) == 0:
            return True, "forming_m5_empty"

        m5_o = float(m5_slice.iloc[0]["open"])
        m5_h = float(m5_slice["high"].max())
        m5_l = float(m5_slice["low"].min())
        m5_c = float(last_c["close"])
        m5_rng = max(m5_h - m5_l, 1e-9)
        m5_body = abs(m5_c - m5_o)
        m5_dir = "call" if m5_c > m5_o else ("put" if m5_c < m5_o else "flat")
        m5_bar_idx = len(m5_slice) - 1  # 0..4 (phút thứ mấy trong nến M5)

        # 1. Kiểm tra màu & lực nến M5 đang hình thành
        # Nếu M5 đang chạy ngược chiều mạnh (thân M5 >= 0.8 pip) -> cảnh báo M1 chỉ là nhịp hồi
        if m5_dir in ("call", "put") and m5_dir != action and (m5_body / pip_size) >= 0.80:
            return False, f"Forming-M5 ngược chiều ({m5_dir.upper()}, body={m5_body/pip_size:.2f}p) -> M1 chỉ là nhịp hồi"

        # 2. Kiểm tra bẫy hồi ngay sau cây nến M1 vừa đóng đè qua mốc z30/z60/z90
        c_o = float(last_c["open"])
        touched = zone_dict.get("touched_zones", []) if isinstance(zone_dict, dict) else []
        for lbl, _lt, zval in touched:
            zv = float(zval)
            # Nến M1 vừa đóng vượt qua mốc cản nhưng khoảng vượt quá mỏng (< 0.35 pip) -> cây sau dễ hồi ngược
            if action == "call" and c_o < zv < m5_c:
                over_pips = (m5_c - zv) / pip_size
                if over_pips < 0.35:
                    return False, f"Thân M1 vừa chớm vượt {lbl} ({over_pips:.2f}p < 0.35p) -> cây sau dễ hồi giảm"
            elif action == "put" and c_o > zv > m5_c:
                over_pips = (zv - m5_c) / pip_size
                if over_pips < 0.35:
                    return False, f"Thân M1 vừa chớm thủng {lbl} ({over_pips:.2f}p < 0.35p) -> cây sau dễ hồi tăng"

        return True, f"Forming-M5 OK (dir={m5_dir.upper()}, bar={m5_bar_idx}/4)"
    except Exception:
        return True, "forming_m5_err"


def _get_zone_stars_early(zone, current_from_ts, log_tracker):
    touched = zone.get('touched_zones', [])
    zone_is_edge = _is_edge_zone(touched)
    m1_at = zone.get('at_m1_zone', zone.get('at_zone_minor', False))

    # [FIX v10.x LOOK-AHEAD BIAS]
    # M5/M15 phải được XÁC NHẬN đóng nến mới được cộng star.
    # Nếu zone_manager chưa cung cấp flag -> default True (an toàn, không cộng).
    m5_is_forming = zone.get('m5_is_forming', False)
    m15_is_forming = zone.get('m15_is_forming', False)

    m5_at = zone.get('at_m5_zone', zone.get('at_zone_major', False)) and not m5_is_forming
    m15_at = zone.get('at_m15_zone', False) and not m15_is_forming

    if ENABLE_ZONE_SUBTYPE_AWARENESS:
        stars = 0
        if m1_at and zone_is_edge:
            stars = 1
        if m1_at and m5_at and zone_is_edge:
            stars = 2
        if m1_at and not zone_is_edge:
            if log_tracker.get('candle_ts') != current_from_ts:
                log_tracker['candle_ts'] = current_from_ts
                log_msg(
                    "      ⚠️ Middle zone touched (z60 not counted as zone*)",
                    "trade"
                )
    else:
        stars = 0
        if m1_at:
            stars = 1
        if m1_at and m5_at:
            stars = 2

    return stars, zone_is_edge, m1_at, m5_at


def should_trigger_tightbox_break_retest(
    box_event, is_tight_flag, entry_price, box_high, box_low,
    body_pips, atr_pips, direction, pip_size=0.0001,
):
    """v9.5 STRICT: chỉ fire TightBox khi thực sự tight + break mạnh + KHÔNG chase.

    Data 30 ngày (10 case):
      - Case 18:19: entry 1.85p DƯỚI box_low → CHASE → LOSE
      - Case 17:15: box 4.75p > 3.5p + body/ATR 0.64 → LOSE
      - Case 16:42, 18:26: body/ATR < 0.8 → LOSE
    """
    try:
        # Guard 1: phải THỰC SỰ tight
        if is_tight_flag is not True:
            return False, f"not_tight({is_tight_flag})"

        if not box_event or box_high is None or box_low is None:
            return False, "no_box"

        # Guard 2: box range <= 3.5 pips (strict hơn config 4.0)
        box_range_pips = (float(box_high) - float(box_low)) / pip_size
        if box_range_pips > 3.5:
            return False, f"box_too_wide({box_range_pips:.1f}p>3.5p)"
        if box_range_pips < 1.0:
            return False, f"box_too_tight({box_range_pips:.1f}p<1.0p)"

        # Guard 3: body breakout >= 0.8 ATR
        body_atr = float(body_pips) / max(float(atr_pips), 0.1)
        if body_atr < 0.8:
            return False, f"break_weak(body/ATR={body_atr:.2f}<0.8)"

        # Guard 4: KHÔNG CHASE — entry cách box edge <= 0.5 pip
        entry = float(entry_price)
        if direction == "call":
            dist_from_edge = (entry - float(box_high)) / pip_size
        else:
            dist_from_edge = (float(box_low) - entry) / pip_size

        if dist_from_edge > 0.5:
            return False, f"CHASE(dist={dist_from_edge:.2f}p>0.5 — chờ retest)"
        if dist_from_edge < -0.3:
            return False, f"inside_box(dist={dist_from_edge:.2f}p)"

        return True, f"OK(range={box_range_pips:.1f}p, body/ATR={body_atr:.2f}, dist={dist_from_edge:.2f}p)"
    except Exception as _e:
        return False, f"err({_e})"


def _has_valid_breakout_context(zone, action):
    event = zone.get('zone_event') or {}
    expected_direction = 'up' if action == 'call' else 'down'
    return (
        str(event.get('type', '')).lower() == 'breakout'
        and str(event.get('direction', '')).lower() == expected_direction
    )

ENABLE_CONTINUOUS_CANDLE_SCORE = True
CONTINUOUS_SCORE_MIN_HARD_BLOCK = 2.5
CONTINUOUS_SCORE_BOOST_THRESHOLD = 8.0


def score_candle_continuous(
    candle: dict,
    atr_params: dict,
    regime: str = "",
    m5_dir: str = "",
    struct_info: dict | None = None,
    zone_info: dict | None = None,
    consistency: float = 0.5,
    tick_push_pips: float = 0.0,
    has_pa: bool = False,
    pip_size: float = 0.0001,
) -> dict:
    """Chấm điểm liên tục (0..10) dựa trên động lượng nến, cấu trúc và zone."""
    o = float(candle.get("open", 0.0))
    h = float(candle.get("high", 0.0))
    l = float(candle.get("low", 0.0))
    c = float(candle.get("close", 0.0))

    rng = max(h - l, 1e-9)
    body = abs(c - o)
    body_ratio = min(1.0, body / rng)
    close_pos = (c - l) / rng  # 1.0 = đóng sát đỉnh, 0.0 = đóng sát đáy

    atr_raw = float(
        atr_params.get("atr_raw")
        or float(atr_params.get("atr_pips", 1.0)) * pip_size
    )
    atr_safe = max(atr_raw, 1e-9)
    body_atr = body / atr_safe

    # Chiều nến cơ sở
    if c > o:
        side = "call"
    elif c < o:
        side = "put"
    else:
        side = None

    # 1. Động lượng (0..4.0)
    m_body = min(1.8, (body_atr / 0.8) * 1.4)
    m_shape = body_ratio * 1.2
    m_close = (close_pos if side == "call" else (1.0 - close_pos if side == "put" else 0.5)) * 0.6
    m_cons = max(0.0, min(0.4, (float(consistency) - 0.4) * 1.0))
    momentum_score = round(min(3.5, (m_body + m_shape + m_close + m_cons) * 0.875), 2)

    # 2. Cấu trúc (0..3.0)
    s_score = 0.0
    reg_up = "UP" in str(regime).upper()
    reg_dn = "DOWN" in str(regime).upper()
    m5_up = str(m5_dir).upper() in ("TANG", "UP", "BULL", "BULLISH")
    m5_dn = str(m5_dir).upper() in ("GIAM", "DOWN", "BEAR", "BEARISH")

    if side == "call":
        if "STRONG_TREND_UP" in str(regime).upper():
            s_score += 1.4
        elif reg_up:
            s_score += 0.9
        elif reg_dn:
            s_score -= 0.8
        if m5_up:
            s_score += 0.8
        elif m5_dn:
            s_score -= 0.6
    elif side == "put":
        if "STRONG_TREND_DOWN" in str(regime).upper():
            s_score += 1.4
        elif reg_dn:
            s_score += 0.9
        elif reg_up:
            s_score -= 0.8
        if m5_dn:
            s_score += 0.8
        elif m5_up:
            s_score -= 0.6

    ev = str((struct_info or {}).get("event", "")).upper()
    if side == "call" and ("BULLISH_BOS" in ev or "BULLISH_RETEST" in ev):
        s_score += 0.8
    elif side == "put" and ("BEARISH_BOS" in ev or "BEARISH_RETEST" in ev):
        s_score += 0.8
    structure_score = round(max(0.0, min(2.5, s_score * 0.833)), 2)

    # 3. Zone & vị trí (0..3.0)
    z_score = 1.2  # điểm nền trung tính khi không chạm/vướng cản sát
    z_info = zone_info or {}
    touched = bool(z_info.get("touched", False))
    near_pips = z_info.get("nearest_dist_pips")
    if touched:
        z_score += 1.0
    elif isinstance(near_pips, (int, float)) and near_pips <= 1.0:
        z_score += 0.6

    # Nếu đi thuận chiều nhưng sát kháng cự/hỗ trợ cản đường (< 1.0 pip) thì giảm nhẹ
    if isinstance(near_pips, (int, float)) and near_pips < 0.8 and not touched:
        z_score -= 0.5
    zone_score = round(max(0.0, min(2.5, z_score * 0.833)), 2)

    # 4. Cộng hưởng PA + Tick 8s (0..1.5)
    bonus = 0.0
    if has_pa:
        bonus += 0.7
    if side == "call" and tick_push_pips > 0.15:
        bonus += min(0.8, tick_push_pips * 1.5)
    elif side == "put" and tick_push_pips < -0.15:
        bonus += min(0.8, abs(tick_push_pips) * 1.5)
    bonus = round(max(0.0, min(1.5, bonus)), 2)

    total = round(min(10.0, momentum_score + structure_score + zone_score + bonus), 2)
    if total >= 8.0:
        stars = 4
    elif total >= 6.5:
        stars = 3
    elif total >= 4.5:
        stars = 2
    else:
        stars = 1 if side else 0

    return {
        "side": side,
        "score": total,
        "stars": stars,
        "breakdown": {
            "momentum": momentum_score,
            "structure": structure_score,
            "zone": zone_score,
            "bonus": bonus,
            "body_atr": round(body_atr, 2),
            "body_ratio": round(body_ratio, 2),
        },
    }


def _safe_float(v, default=0.0):
    try:
        f = float(v)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError):
        return default


def _build_continuous_score_payload(
    last_row,
    atr_params,
    regime,
    trend,
    sideways,
    market_structure,
    zone,
    sideways_diag,
    tick_info_obj,
    has_pa,
    target_side=None,
    pip_size=None,
):
    """Chuẩn hóa dữ liệu và gọi score_candle_continuous cho hướng tín hiệu."""
    if pip_size is None:
        pip_size = PIP_SIZE

    side_norm = str(target_side or "").strip().lower()
    if side_norm not in ("call", "put"):
        raise ValueError(f"target_side must be 'call' or 'put', got {target_side!r}")

    # --- Candle (fail-safe cho None/NaN) ---
    candle_dict = {
        "open":  _safe_float(last_row.get("open")),
        "high":  _safe_float(last_row.get("high")),
        "low":   _safe_float(last_row.get("low")),
        "close": _safe_float(last_row.get("close")),
    }
    # Giữ nguyên OHLC thực tế của nến để chấm điểm trung thực

    # --- Structure (an toàn với M1=None) ---
    m5_dir_str = _trend_str(trend, sideways)
    m1_struct = ((market_structure or {}).get("M1") or {}) if isinstance(market_structure, dict) else {}
    struct_info = {
        "event":     m1_struct.get("structure_event") or m1_struct.get("bos") or "",
        "structure": m1_struct.get("structure") or "",
    }

    # --- Zone ---
    z_dict = zone if isinstance(zone, dict) else {}
    touched = bool(
        z_dict.get("touched_zones")
        or z_dict.get("at_m1_zone") or z_dict.get("at_zone_minor")
        # NOTE: nếu muốn tính cả M5 zone, bổ sung at_m5_zone/at_zone_major tại đây.
    )
    nearest_pips = None
    nearest_raw = z_dict.get("nearest")
    if nearest_raw is not None:
        near_val = _safe_float(nearest_raw, default=float("nan"))
        if math.isfinite(near_val):
            close_val = candle_dict["close"]
            nearest_pips = abs(close_val - near_val) / pip_size

    # --- Consistency (an toàn với layers=None) ---
    consistency_val = 0.5
    if isinstance(sideways_diag, dict):
        chop_layer = ((sideways_diag.get("layers") or {}).get("chop") or {})
        raw_cons = chop_layer.get("consistency")
        if isinstance(raw_cons, (int, float)) and not isinstance(raw_cons, bool):
            cand = float(raw_cons)
            if math.isfinite(cand) and 0.0 <= cand <= 1.0:
                consistency_val = cand

    # --- Tick push (an toàn None, normalize case) ---
    tick_push_val = 0.0
    if isinstance(tick_info_obj, dict) and tick_info_obj.get("available"):
        raw = tick_info_obj.get("aligned_push_pips")
        raw_f = _safe_float(raw, default=0.0)
        if math.isfinite(raw_f):
            tick_push_val = raw_f if side_norm == "call" else -raw_f

    return score_candle_continuous(
        candle=candle_dict,
        atr_params=atr_params or {},
        regime=regime or "",
        m5_dir=m5_dir_str,
        struct_info=struct_info,
        zone_info={"touched": touched, "nearest_dist_pips": nearest_pips},
        consistency=consistency_val,
        tick_push_pips=tick_push_val,
        has_pa=bool(has_pa),
        pip_size=pip_size,
    )
# ============ v8.7.R2: ATR-NORMALIZED HELPERS ============

# ============ 5. ATR NORMALIZATION & COMPRESSION HELPERS ============
def _get_trend_strength(df, lookback=None):
    if lookback is None:
        lookback = ATR_NORM_LOOKBACK
    if isinstance(lookback, bool) or not isinstance(lookback, int) or lookback < 1:
        return 0.0
    if df is None or len(df) < lookback + 1:
        return 0.0

    atr = calculate_atr_simple(df, 14)
    if atr <= 0:
        return 0.0

    try:
        closes = [float(value) for value in df['close'].iloc[-(lookback + 1):].values]
        move = abs(closes[-1] - closes[0])
        return move / atr
    except (KeyError, TypeError, ValueError, IndexError, AttributeError):
        return 0.0


def _is_m15_extended(df_m15, threshold=None):
    if threshold is None:
        threshold = M15_EXTENDED_THRESHOLD
    if (
        isinstance(threshold, bool)
        or not isinstance(threshold, (int, float))
        or not math.isfinite(threshold)
        or threshold < 0
    ):
        return False
    if df_m15 is None or len(df_m15) < 2:
        return False

    atr15 = calculate_atr_simple(df_m15, 14)
    if atr15 <= 0:
        return False

    try:
        last = df_m15.iloc[-1]
        move = abs(float(last['close']) - float(last['open']))
        return (move / atr15) > threshold
    except (KeyError, TypeError, ValueError, IndexError, AttributeError):
        return False


def _is_m5_compressed_in_m15(df_m5, df_m15, lookback=None):
    if lookback is None:
        lookback = M5_COMPRESSION_LOOKBACK
    if isinstance(lookback, bool) or not isinstance(lookback, int) or lookback < 1:
        return False, 0.0
    if df_m5 is None or len(df_m5) < lookback:
        return False, 0.0
    if df_m15 is None or len(df_m15) < 1:
        return False, 0.0

    try:
        m15_last = df_m15.iloc[-1]
        m15_high = float(m15_last['high'])
        m15_low = float(m15_last['low'])
        m15_range = m15_high - m15_low
        if m15_range <= 0:
            return False, 0.0

        m5_recent = df_m5.iloc[-lookback:]
        m5_high = float(m5_recent['high'].max())
        m5_low = float(m5_recent['low'].min())
        m5_range = m5_high - m5_low
        inside = (
            m5_low >= m15_low - M15_CONTAINMENT_TOLERANCE
            and m5_high <= m15_high + M15_CONTAINMENT_TOLERANCE
        )
        ratio = m5_range / m15_range
        return inside and ratio < M5_COMPRESSION_RATIO, ratio
    except (KeyError, TypeError, ValueError, IndexError, AttributeError):
        return False, 0.0


# ============ TRADE COUNTER ============

# ============ 6. TRADE COUNTER & PERSISTENCE ============
_trades_today = {'count': 0, 'date': datetime.now().date()}
_COUNTER_FILE = os.path.join("logs", "trade_counter.json")


def _load_counter():
    try:
        if not os.path.exists(_COUNTER_FILE):
            return
        with open(_COUNTER_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        date_str = data.get('date')
        if date_str:
            try:
                _trades_today['date'] = datetime.fromisoformat(date_str).date()
            except (ValueError, TypeError):
                _trades_today['date'] = datetime.now().date()
        _trades_today['count'] = int(data.get('count', 0))
    except Exception as e:
        logging.warning(f"[counter] Unable to load: {e}")


def _save_counter():
    try:
        with open(_COUNTER_FILE, 'w', encoding='utf-8') as f:
            json.dump({'date': _trades_today['date'].isoformat(),
                       'count': _trades_today['count']}, f)
    except Exception as e:
        logging.warning(f"[counter] Unable to save: {e}")


def _get_trades_today():
    today = datetime.now().date()
    if _trades_today['date'] != today:
        _trades_today['date'] = today
        _trades_today['count'] = 0
        _save_counter()
    return _trades_today['count']


def _increment_trades_today():
    _get_trades_today()
    _trades_today['count'] += 1
    _save_counter()


# ============ CONFIG TIMEOUTS ============

# ============ 7. NETWORK, CACHE & PARALLEL DATA FETCHING ============
NEWS_RANGE_THRESHOLD = 0.0025
NEWS_LOOKBACK_CANDLES = 3
NEWS_COOLDOWN_ENABLED = True

BALANCE_IDLE_INTERVAL = 60
BALANCE_PENDING_INTERVAL = 20
BALANCE_ACTIVE_WINDOW = 120
BALANCE_LOG_THRESHOLD = 0.01
TRADE_LOCK_TIMEOUT = 10

TIMEOUT_GET_BALANCE = 12
TIMEOUT_CHECK_CONNECT = 5
TIMEOUT_GET_CANDLES = 10
TIMEOUT_EXECUTE_TRADE = 10
CHART_LIVE_UPDATE_INTERVAL = 15

CONNECT_CHECK_INTERVAL = 300
COUNTDOWN_POLL_INTERVAL = 5

ENABLE_ASSET_CHECK = True
ASSET_CHECK_TIMEOUT = 15
ASSET_COOLDOWN_ON_FAILURE = 60

ENABLE_M15_TREND = True
CONNECT_WAIT_LOG_INTERVAL = 30
SOCKET_DEFAULT_TIMEOUT = 10

_iq_holder = {'iq': None}
_stop_event = threading.Event()
_last_bal = {'value': None}
_last_bal_lock = threading.Lock()
_balance_request_lock = threading.Lock()
_BALANCE_BUSY = object()

_knowledge_brain = None
_meta_labeler_gate = None
_ai_meta_labeler = None
_meta_brain = None
_balance_unavailable = False

# ============ PERFORMANCE STATE ============
_cache_lock = threading.RLock()
_connect_cache = {'last_check': 0.0, 'last_ok': True}
_candle_cache = {
    'm5':  {'bucket': -1, 'df': None},
    'm15': {'bucket': -1, 'df': None},
}
_countdown_poll = {'last': 0.0}
_phase_times = {}
_phase_times_lock = threading.Lock()
_stats_holder = {'stats': None}
_risk_mgr_holder = {'manager': None}
_tracker_holder = {'tracker': None}
_pending_results_lock = threading.RLock()
_last_trade_time = {'ts': 0.0}
_latency_history = {
    'fetch_candles': [],
    'scan_inputs_parallel': [],
}
_latency_p95_counter = {'n': 0}
_candle_executor = ThreadPoolExecutor(max_workers=3, thread_name_prefix="CandleFetch")
atexit.register(lambda: _candle_executor.shutdown(wait=False))


def _get_last_balance():
    with _last_bal_lock:
        return _last_bal['value']


def _set_last_balance(value):
    with _last_bal_lock:
        _last_bal['value'] = value


# ============ TIMING HELPERS ============
class _phase:
    """Context manager đo thời gian từng phase. Cộng dồn vào _phase_times."""
    __slots__ = ('label', 't0')

    def __init__(self, label):
        self.label = label
        self.t0 = 0.0

    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, *args):
        dt = (time.perf_counter() - self.t0) * 1000
        with _phase_times_lock:
            _phase_times[self.label] = _phase_times.get(self.label, 0.0) + dt


def _flush_phase_times():
    with _phase_times_lock:
        if not _phase_times:
            return
        snapshot = dict(_phase_times)
        _phase_times.clear()

    if snapshot:
        # --- rolling buffer ---
        for _key in _latency_history:
            if _key in snapshot:
                _latency_history[_key].append(snapshot[_key])
                if len(_latency_history[_key]) > 30:
                    _latency_history[_key].pop(0)

        parts = " | ".join(
            f"{k}={v:.0f}ms"
            for k, v in sorted(snapshot.items(), key=lambda x: -x[1])[:8]
        )
        log_msg(f"      ⏱️ cycle: {parts}", "trade")

        # --- p50/p95 mỗi 10 cycle (~10 phút) ---
        _latency_p95_counter['n'] += 1
        if _latency_p95_counter['n'] % 10 == 0:
            stats_parts = []
            for _key, _samples in _latency_history.items():
                if len(_samples) >= 5:
                    _s = sorted(_samples)
                    _p50 = _s[len(_s) // 2]
                    _p95 = _s[min(int(len(_s) * 0.95), len(_s) - 1)]
                    stats_parts.append(
                        f"{_key} p50/p95={_p50:.0f}/{_p95:.0f}ms (n={len(_s)})"
                    )
            if stats_parts:
                log_msg(f"      📊 latency: " + " | ".join(stats_parts), "trade")


# ============ CACHED CHECK_CONNECT ============
def _is_connected_cached(iq):
    now = time.time()
    if now - _connect_cache['last_check'] < CONNECT_CHECK_INTERVAL:
        return _connect_cache['last_ok']
    ok = call_with_timeout(
        iq.check_connect, timeout=TIMEOUT_CHECK_CONNECT,
        default=False, name="check_connect")
    _connect_cache['last_check'] = now
    _connect_cache['last_ok'] = bool(ok)
    return bool(ok)


def _invalidate_candle_cache():
    with _cache_lock:
        _candle_cache['m5'] = {'bucket': -1, 'df': None}
        _candle_cache['m15'] = {'bucket': -1, 'df': None}


def _invalidate_connection_cache():
    with _cache_lock:
        _connect_cache['last_check'] = 0.0


def _closed_candles(frame, timeframe_seconds, now=None):
    if frame is None:
        return None
    if timeframe_seconds <= 0:
        raise ValueError("Candle timeframe must be positive.")
    if 'from' not in frame.columns:
        return frame.iloc[0:0].copy()

    now = time.time() if now is None else float(now)
    return frame.loc[
        frame['from'] + timeframe_seconds <= now
    ].reset_index(drop=True)


# ============ PARALLEL CANDLE FETCH ============
def _fetch_candles_parallel(iq):
    now = time.time()
    m5_bucket = int(now // 300)
    m15_bucket = int(now // 900)

    fut_m5 = None
    fut_m15 = None
    with _cache_lock:
        cached_m5 = _candle_cache['m5']
        cached_m15 = _candle_cache['m15']

    ex = _candle_executor
    fut_m1 = ex.submit(
        call_with_timeout, get_candles, iq, TRADING_ASSET, CANDLE_TIME,
        CANDLE_NUMBER, timeout=TIMEOUT_GET_CANDLES, default=None, name="M1")

    if not (cached_m5['bucket'] == m5_bucket and cached_m5['df'] is not None):
        fut_m5 = ex.submit(
            call_with_timeout, get_candles, iq, TRADING_ASSET, 300, 60,
            timeout=TIMEOUT_GET_CANDLES, default=None, name="M5")

    need_m15 = (
        ENABLE_M15_TREND
        or ENABLE_M15_ZONE_SYSTEM
        or ENABLE_MARKET_STRUCTURE
    )
    if need_m15:
        if not (cached_m15['bucket'] == m15_bucket and cached_m15['df'] is not None):
            fut_m15 = ex.submit(
                call_with_timeout, get_candles, iq, TRADING_ASSET, 900,
                M15_CANDLE_NUMBER,
                timeout=TIMEOUT_GET_CANDLES, default=None, name="M15")

    df = fut_m1.result()
    df_m5 = fut_m5.result() if fut_m5 else cached_m5['df']
    if need_m15:
        df_m15 = fut_m15.result() if fut_m15 else cached_m15['df']
    else:
        df_m15 = None

    fetched_at = time.time()
    if fut_m5 and df_m5 is not None:
        df_m5 = _closed_candles(df_m5, 300, fetched_at)
    if fut_m15 and df_m15 is not None:
        df_m15 = _closed_candles(df_m15, 900, fetched_at)
    with _cache_lock:
        if fut_m5 and df_m5 is not None:
            _candle_cache['m5'] = {'bucket': m5_bucket, 'df': df_m5}
        if fut_m15 and df_m15 is not None:
            _candle_cache['m15'] = {'bucket': m15_bucket, 'df': df_m15}

    return df, df_m5, df_m15


def _run_timed_phase(label, callback, *args, **kwargs):
    with _phase(label):
        return callback(*args, **kwargs)


def _fetch_scan_inputs(iq):
    """Dùng số dư cached từ luồng nền và chỉ fetch nến để đạt tốc độ tối đa."""
    cached_bal = _get_last_balance()
    with _phase("fetch_candles"):
        candles = _fetch_candles_parallel(iq)
    if cached_bal is not None and cached_bal > 0:
        return cached_bal, candles
    balance = _run_timed_phase("scan_balance", _get_balance, iq, default=0.0, name="scan_balance")
    return balance, candles



def _chart_live_updater_thread(dashboard):
    while not _stop_event.is_set():
        cycle_started = time.monotonic()
        iq = _iq_holder.get("iq")
        live_candle = None
        if iq is not None:
            candles = call_with_timeout(
                get_candles_raw,
                iq,
                TRADING_ASSET,
                CANDLE_TIME,
                2,
                time.time(),
                timeout=TIMEOUT_GET_CANDLES,
                default=None,
                name="chart_live",
            )
            live_candle = prepare_live_chart_candle(candles, CANDLE_TIME)

        dashboard_updates = {"forming_candle": live_candle}
        if live_candle is not None:
            dashboard_updates["last_price"] = live_candle["close"]
        dashboard.update(**dashboard_updates)

        remaining = max(
            0.0,
            CHART_LIVE_UPDATE_INTERVAL - (time.monotonic() - cycle_started),
        )
        if _stop_event.wait(remaining):
            return


def _get_balance(iq, default=None, name="get_balance", busy_default=None,
                 retries=1, retry_delay=1.0):
    for attempt in range(retries):
        if not _balance_request_lock.acquire(blocking=False):
            return default if busy_default is None else busy_default
        try:
            val = call_with_timeout(
                iq.get_balance,
                timeout=TIMEOUT_GET_BALANCE,
                default=None,
                name=f"{name}_try{attempt+1}",
            )
        finally:
            _balance_request_lock.release()

        if val is None:
            if attempt < retries - 1:
                logging.warning(
                    f"[{name}] attempt {attempt+1}/{retries} failed (timeout), "
                    f"retry in {retry_delay}s"
                )
                time.sleep(retry_delay)
            continue

        try:
            bal_f = float(val)
            if bal_f >= 0:
                return bal_f
        except (TypeError, ValueError):
            pass

    logging.error(f"[{name}] all {retries} attempts failed; returning default={default}")
    return default



# ============ 8. BACKGROUND THREADS (WATCHDOG, BALANCE, CHART) ============
_countdown_active = {'flag': False}
_countdown_result_callback = None
_last_processed_candle_from = {'ts': None}
_asset_cooldown = {}
_asset_closed_strikes = {}
_asset_status_cache = {'status': None, 'timestamp': 0}
ASSET_CACHE_TTL = 120
_stale_tracker = {'ohlc': None, 'count': 0}
_regime_tracker = {'last_stable': None}
_middle_zone_log_tracker = {'candle_ts': None}


# ============ COOLDOWN ============
def _set_asset_cooldown(asset, seconds, reason=None):
    _asset_cooldown[asset] = time.time() + seconds
    end_str = datetime.fromtimestamp(_asset_cooldown[asset]).strftime('%H:%M:%S')
    _strike = _asset_closed_strikes.get(asset, 0) if reason == 'asset_closed' else 0
    _strike_str = f" (strike {_strike})" if _strike > 0 else ""
    log_msg(
        f"      Asset cooldown: {asset} paused for {seconds}s{_strike_str} (until {end_str})",
        "warning",
    )


def _is_asset_in_cooldown(asset):
    exp = _asset_cooldown.get(asset)
    if not exp:
        return False, 0
    if time.time() < exp:
        return True, int(exp - time.time())
    _asset_cooldown.pop(asset, None)
    return False, 0


# ============ HEARTBEAT ============
WATCHDOG_TIMEOUT = 150
_last_heartbeat = {'ts': time.time()}


def _heartbeat():
    _last_heartbeat['ts'] = time.time()


set_heartbeat_fn(_heartbeat)


def _watchdog_thread(dashboard):
    log_msg(f"Watchdog started (timeout {WATCHDOG_TIMEOUT}s)")
    while not _stop_event.is_set():
        try:
            elapsed = time.time() - _last_heartbeat['ts']
            if elapsed > WATCHDOG_TIMEOUT:
                log_msg(f"WATCHDOG: main thread stalled {elapsed:.0f}s - exit", "error")
                os._exit(1)
        except Exception:
            pass
        _stop_event.wait(15)
    log_msg("Watchdog stopped")


def _balance_updater_thread(dashboard):
    log_msg(
        f"Balance updater started (adaptive: idle={BALANCE_IDLE_INTERVAL}s, "
        f"active={BALANCE_PENDING_INTERVAL}s)"
    )
    balance_timeout_count = [0]
    global _balance_unavailable

    while not _stop_event.is_set():
        wait_interval = BALANCE_IDLE_INTERVAL
        try:
            has_pending = False
            stats_now = _stats_holder['stats']
            if stats_now is not None:
                try:
                    has_pending = bool(stats_now.get_ready_pending())
                except Exception:
                    has_pending = False

            recent_trade = (time.time() - _last_trade_time['ts']) < BALANCE_ACTIVE_WINDOW

            iq = _iq_holder.get('iq')
            if iq is None:
                _stop_event.wait(BALANCE_IDLE_INTERVAL)
                continue

            ping_started = time.perf_counter()
            bal = _get_balance(iq, default=None, name="balance_updater",
                               busy_default=_BALANCE_BUSY)

            if bal is _BALANCE_BUSY:
                pass
            elif bal is not None and bal > 0:
                ping_latency_ms = round((time.perf_counter() - ping_started) * 1000)
                ping_quality = ("GOOD" if ping_latency_ms <= 350
                                else "MODERATE" if ping_latency_ms <= 600
                                else "SLOW")
                bal_f = float(bal)
                dashboard.update(
                    current_balance=bal_f, ping_latency_ms=ping_latency_ms,
                    ping_quality=ping_quality, ping_connected=True,
                )
                previous_balance = _get_last_balance()
                if (not _countdown_active['flag']
                        and previous_balance is not None
                        and abs(bal_f - previous_balance) > BALANCE_LOG_THRESHOLD):
                    delta = bal_f - previous_balance
                    log_msg(
                        f"[BALANCE] ${previous_balance:.2f} → ${bal_f:.2f} "
                        f"(delta={delta:+.2f})",
                        "trade"
                    )
                _set_last_balance(bal_f)
                balance_timeout_count[0] = 0

                if _balance_unavailable:
                    log_msg("✅ [BALANCE] Recovered — trading unblocked", "trade")
                    _balance_unavailable = False
            else:
                balance_timeout_count[0] += 1
                dashboard.update(
                    ping_latency_ms=None, ping_quality="NO RESPONSE",
                    ping_connected=False,
                )
                if balance_timeout_count[0] in (5, 20, 50):
                    log_msg(
                        f"      ⚠️ Balance timeout #{balance_timeout_count[0]}",
                        "warning"
                    )
                if balance_timeout_count[0] >= 3:
                    if not _balance_unavailable:
                        log_msg(
                            "⚠️ [BALANCE] 3 consecutive failures — blocking trades",
                            "warning"
                        )
                    _balance_unavailable = True

            wait_interval = (
                BALANCE_PENDING_INTERVAL
                if (has_pending or recent_trade)
                else BALANCE_IDLE_INTERVAL
            )
        except Exception:
            logging.exception("balance updater exception")
            dashboard.update(ping_latency_ms=None, ping_quality="NO RESPONSE",
                             ping_connected=False)
            wait_interval = BALANCE_IDLE_INTERVAL

        _stop_event.wait(wait_interval)

    log_msg("Balance updater stopped")


# ============ COUNTDOWN ============
def countdown(wait_seconds, message="Waiting", dashboard=None):
    _countdown_active['flag'] = True
    show_stdout_countdown = (
        sys.stdout is not None and not isinstance(sys.stdout, _LoggerStream)
    )
    try:
        if dashboard is not None:
            dashboard.update(
                countdown_message=message,
                countdown_deadline=time.time() + wait_seconds,
            )
        for i in range(wait_seconds, 0, -1):
            _heartbeat()
            if dashboard is not None and not dashboard.is_running():
                return False
            if _countdown_result_callback is not None:
                _countdown_result_callback()
            if show_stdout_countdown:
                sys.stdout.write(
                    f"\r[{datetime.now().strftime('%H:%M:%S')}] "
                    f"{message}... {i}s left   "
                )
                sys.stdout.flush()
            if _stop_event.wait(1):
                return False
        if show_stdout_countdown:
            sys.stdout.write("\r" + " " * 80 + "\r")
            sys.stdout.flush()
        return True
    finally:
        if dashboard is not None:
            dashboard.update(countdown_message=None, countdown_deadline=None)
        _countdown_active['flag'] = False


def wait_until_next_minute(
    dashboard=None,
    buffer=1,
    *,
    mark_signal_skip=True,
    signal_reason=None,
):
    if dashboard is not None and mark_signal_skip:
        dashboard.update(
            current_signal="SKIP",
            current_signal_reason=(
                signal_reason or "No trade placed in this scan; check the scan log."
            ),
        )
    now = datetime.now()
    next_min = (now + timedelta(minutes=1)).replace(second=0, microsecond=0)
    wait = max(1, math.ceil((next_min - now).total_seconds()))
    return countdown(wait, "Waiting for next candle", dashboard)


def _m5_position_for_scan_time(scan_started_at):
    return int(scan_started_at.timestamp() // CANDLE_TIME) % 5


def _is_live_entry_window_open(scan_started_at, current_time):
    scan_minute = scan_started_at.replace(second=0, microsecond=0)
    current_minute = current_time.replace(second=0, microsecond=0)
    return (
        scan_minute == current_minute
        and scan_started_at.second <= MAX_LIVE_SCAN_START_DELAY_SECONDS
        and current_time.second <= MAX_LIVE_ENTRY_DELAY_SECONDS
    )


def _should_skip_live_trade_for_m5_position(position):
    # Thực chiến chứng minh M0 (phút mở nến M5) đạt 0W/5L (WR=0.0%, -$5.00) -> luôn khóa M0; giữ M1..M4 (WR=61.9%, +$2.92)
    if SKIP_M5_FIRST_MINUTE and position == 0:
        return True
    if OPTION_TYPE == "TURBO" and TRADE_EXPIRY_SECONDS <= 60:
        return False
    return bool(SKIP_M5_LAST_MINUTE and position == 4)


def _can_bypass_f2_volume(setup_stars, zone_stars, pattern_names, has_br,
                          session=None):
    """Apply strict volume bypass qualification before any session relaxation."""
    # v9.0 PATCH: PREMIUM BYPASS for high-conviction signals (all sessions).
    # Rationale: 4-star setup + 2+ PA + zone was blocked by NEWYORK-late volume.
    # Rollback: comment out this block to restore original behavior.
    if (setup_stars >= 4
            and zone_stars >= 1
            and (len(pattern_names) >= 2
                 or _count_independent_pa(pattern_names) >= 2)):
        return True

    if ENABLE_F2_STRICT:
        return (
            setup_stars >= F2_STRICT_MIN_SETUP_STARS
            and zone_stars >= 1
            and (
                has_br
                or _v8_has_true_reversal(pattern_names)
            )
        )

    if ENABLE_SESSION_AWARE_VOLUME and session in ('ASIA', 'NEWYORK', 'LATE_NY'):
        # v9.0 PATCH: extend relief to NEWYORK/LATE_NY (also thin tick-volume).
        if session == 'ASIA':
            _min_stars = ASIA_VOLUME_BYPASS_MIN_STARS
            _min_pa = ASIA_VOLUME_BYPASS_MIN_PA
        else:
            _min_stars = 3
            _min_pa = 3
        return (
            setup_stars >= _min_stars
            or _count_independent_pa(pattern_names) >= _min_pa
        )

    return setup_stars >= MIN_STARS_FOR_VOLUME_BYPASS

def _evaluate_f2_volume(df, session, setup_stars, zone_stars,
                       pattern_names, has_br, min_ratio_default=1.2,
                       tick_surge_bypass=False):
    """Đánh giá toàn bộ F2 volume gate (v8.8).

    A TICK-8S surge may identify an already-qualified bypass, but never
    bypasses the configured setup, zone, and strong-pattern requirements.

    Args:
        min_ratio_default: ngưỡng volume cho session non-ASIA. Caller
                          truyền cfg369.MinVolumeRatio để giữ nguyên
                          behavior gốc.
        tick_surge_bypass: True → tag a qualified bypass as tick-confirmed.
                          It does not relax the F2 qualification.

    Fail-open (passed=True) khi:
      - df rỗng/invalid
      - volume_confirmed raise exception
      - bypass rules khớp

    Fail-closed (passed=False) khi:
      - không bypass được VÀ volume < threshold
    """
    if df is None or len(df) < 1:
        return True, "F2 skipped: no candle data (fail-open)"

    # Bypass always obeys the active F2 qualification, including during Asia.
    bypass_allowed = _can_bypass_f2_volume(
        setup_stars,
        zone_stars,
        pattern_names,
        has_br,
        session=session,
    )
    if tick_surge_bypass and bypass_allowed:
        return True, "bypass by TICK-SURGE with strict F2 qualification"
    if bypass_allowed:
        return True, (
            f"bypass (setup={setup_stars}★, "
            f"zone={zone_stars}★, "
            f"PA={len(pattern_names)}, "
            f"session={session})"
        )

    # 2) Threshold theo session — v8.11 nới cho LATE_NY/NEWYORK
    if ENABLE_SESSION_AWARE_VOLUME and session == 'ASIA':
        ratio = ASIA_VOLUME_RELAX_RATIO
        ratio_tag = f"ASIA {ratio:.1f}×"
    elif ENABLE_SESSION_AWARE_VOLUME and session in ('NEWYORK', 'LATE_NY'):
        # Tick volume cuối NY thấp giả tạo — nới threshold
        ratio = min(min_ratio_default, 0.60)  # v9.0: 0.75->0.60 for late-NY
        ratio_tag = f"{session} {ratio:.2f}× (relaxed)"
    elif ENABLE_SESSION_AWARE_VOLUME and session == 'LONDON':
        ratio = min(min_ratio_default, 0.85)
        ratio_tag = f"LONDON {ratio:.2f}× (relaxed)"
    else:
        ratio = min_ratio_default
        ratio_tag = f"default {ratio:.2f}×"

    # 3) Volume check
    try:
        confirmed = volume_confirmed(
            df, len(df) - 1, period=20, min_ratio=ratio
        )
    except Exception as exc:
        return True, f"F2 error, fail-open: {type(exc).__name__}: {exc}"

    if confirmed:
        return True, f"volume ≥ {ratio_tag} SMA20"
    return False, f"volume < {ratio_tag} SMA20"


# ============ 9. BROKER CONNECTION & PENDING TRADE RESOLUTION ============
def connect_iq_with_heartbeat(broker=None, **kwargs):
    _orig = socket.getdefaulttimeout()
    socket.setdefaulttimeout(SOCKET_DEFAULT_TIMEOUT)
    _heartbeat()

    result = {'done': False, 'iq': None, 'exception': None}
    t_start = time.time()
    next_wait_log = t_start + CONNECT_WAIT_LOG_INTERVAL

    def _run():
        try:
            if _HAS_BROKER_FRAMEWORK and USE_BROKER_FRAMEWORK:
                _b = broker
                broker_name = getattr(_b, "name", None) or get_broker_name()
                logging.info("[broker] using adapter: %s (%s)",
                             broker_name, get_broker_display_name(broker_name))
                if _b is None:
                    _b = create_broker(broker_name)
                _connect_broker(_b, **kwargs)
                result['iq'] = _b
            else:
                result['iq'] = connect_iq(**kwargs)
        except Exception as e:
            result['exception'] = e
        finally:
            result['done'] = True

    t = threading.Thread(target=_run, daemon=True, name="ConnectWorker")
    t.start()
    while not result['done']:
        t.join(timeout=1)
        now = time.time()
        if now - t_start >= 20:
            logging.error("IQ Option connection hung > 20s — aborting attempt")
            raise TimeoutError("connect_iq_with_heartbeat timed out after 20s")
        _heartbeat()
        if now >= next_wait_log:
            logging.warning("IQ Option connection pending after %ss", int(now - t_start))
            next_wait_log = now + CONNECT_WAIT_LOG_INTERVAL

    socket.setdefaulttimeout(_orig)
    _heartbeat()
    if result['exception']:
        raise result['exception']
    return result['iq']


# ============ CHECK PENDING ============
def check_pending_results(iq, stats, risk_mgr):
    with _pending_results_lock:
        return _check_pending_results_impl(iq, stats, risk_mgr)


def _check_pending_results_impl(iq, stats, risk_mgr):
    has_new = False
    for t in stats.get_ready_pending():
        try:
            order_id = t["id"]
            state, pnl = get_trade_result(order_id)
            if state is None:
                continue

            if state == 'unknown':
                tracker = _tracker_holder.get('tracker')
                if tracker is not None and tracker.is_pending(order_id):
                    if pnl is None or abs(float(pnl)) <= TradeTracker.ZERO_TOL:
                        continue
                if pnl is not None and abs(pnl) > TradeTracker.ZERO_TOL:
                    inferred = 'win' if pnl > 0 else 'loss'
                    if _knowledge_brain is not None:
                        for kb_ctx in t.get('kb_contexts', []):
                            try:
                                _knowledge_brain.observe(
                                    kb_ctx.get('pattern', 'unknown'),
                                    kb_ctx.get('action', 'unknown'),
                                    kb_ctx, inferred, source="live")
                            except Exception as e:
                                logging.warning(f"KB observe: {e}")
                    # v8.14 COMBO-TRACK: observe combo pattern WR
                    _combo_pats = [
                        p for p in str(t.get('pattern', '')).split('+')
                        if p and p not in ('Z', 'M-Pattern', 'combo')
                    ]
                    if len(_combo_pats) >= 2 and hasattr(_knowledge_brain, "observe_combo"):
                        try:
                            _knowledge_brain.observe_combo(
                                _combo_pats,
                                t.get('action', 'call'),
                                {'regime': t.get('regime'), 'session': t.get('session')},
                                inferred,
                            )
                            log_msg(
                                f"   🧬 [COMBO] {'+'.join(_combo_pats)} {inferred.upper()} observed",
                                "trade",
                            )
                        except Exception as _ce:
                            logging.warning(f"COMBO observe: {_ce}")
                    _mark_tracker_watcher_result(order_id, inferred, pnl)
                    stats.record_result(order_id, inferred, t["amount"], pnl=pnl)
                    _observe_meta_trade_result(inferred, pnl, t.get('kb_contexts', []))
                    if inferred == "win":
                        risk_mgr.add_win()
                    elif inferred == "loss":
                        risk_mgr.add_loss()
                    log_msg(f"   {'WIN' if inferred=='win' else 'LOSS'} "
                            f"{t['id']} ({t.get('pattern','?')}): {pnl:+.2f} [inferred]",
                            "trade")
                    has_new = True
                else:
                    # Không thể xác định kết quả → KHÔNG mark draw, giữ pending
                    log_msg(
                        f"   ⚠️ [PENDING-UNKNOWN] {order_id} ({t.get('pattern','?')}) "
                        f"state=unknown pnl=None — giữ pending chờ tracker",
                        "warning",
                    )
                continue

            if state in ('win', 'loss') and _knowledge_brain is not None:
                kb_contexts = t.get('kb_contexts', [])
                for kb_ctx in kb_contexts:
                    try:
                        _knowledge_brain.observe(
                            kb_ctx.get('pattern', 'unknown'),
                            kb_ctx.get('action', 'unknown'),
                            kb_ctx, state, source="live")
                    except Exception as e:
                        logging.warning(f"KB observe: {e}")
                if kb_contexts and KNOWLEDGE_BRAIN_VERBOSE:
                    kb_stats = _knowledge_brain.get_stats()
                    log_msg(
                        f"   🧠 KB updated {len(kb_contexts)} patterns "
                        f"with {state.upper()} (posterior: {kb_stats['n_keys']} keys)",
                        "trade")

            stats.record_result(order_id, state, t["amount"], pnl=pnl)
            if state in ('win', 'loss'):
                _observe_meta_trade_result(state, pnl, t.get('kb_contexts', []))
            if state == "win":
                risk_mgr.add_win()
            elif state == "loss":
                risk_mgr.add_loss()
            _mark_tracker_watcher_result(order_id, state, pnl)

            result_tag = {"win": "WIN", "loss": "LOSS", "draw": "DRAW"}.get(state, "?")
            _wr20_val = "-"
            try:
                if _meta_brain is not None:
                    _wr20_val = _meta_brain.get_self_awareness_report().get("wr_20", "-")
            except Exception:
                pass
            _send_n8n_signal_async({
                "event": "RESULT",
                "asset": TRADING_ASSET,
                "side": str(t.get("action", "")).upper(),
                "pattern": t.get("pattern", "?"),
                "result": result_tag,
                "expiry": f"{TRADE_EXPIRY_MINUTES}m",
                "wr20": _wr20_val,
                "time": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
            })
            log_msg(f"   {result_tag} {t['id']} ({t.get('pattern','?')}): {pnl:+.2f}",
                    "trade")
            has_new = True
        except Exception as e:
            logging.error(f"Error checking trade {t.get('id','?')}: {e}")
    # v10.x: Flow tracker check (chỉ chạy ngoài countdown để tránh gọi lặp mỗi 5s)
    if not _countdown_active['flag'] and _flow_tracker is not None and _flow_router is not None:
        try:
            def _get_current_price():
                _ohlc = _stale_tracker.get('ohlc')
                if isinstance(_ohlc, tuple) and len(_ohlc) >= 4 and _ohlc[3] > 0:
                    return float(_ohlc[3])
                return None
            _flow_processed = _flow_tracker.check_expired(_flow_router, _get_current_price)

            if _flow_processed > 0:
                log_msg(f'      🌊 [FLOW-LEARN] Processed {_flow_processed} expired flow trades', 'trade')
        except Exception as _fc_err:
            log_msg(f'      ⚠️ [FLOW-CHECK] fail: {_fc_err}', 'warning')
    return has_new


def _mark_tracker_watcher_result(trade_id, outcome, pnl):
    tracker = _tracker_holder.get('tracker')
    if tracker is not None:
        tracker.mark_resolved(
            trade_id,
            outcome,
            pnl=pnl,
            already_learned=True,
            source='executor_watcher',
        )


def _handle_tracker_resolution(record):
    if record.get('already_learned'):
        return

    with _pending_results_lock:
        stats = _stats_holder.get('stats')
        risk_mgr = _risk_mgr_holder.get('manager')
        if stats is None or risk_mgr is None:
            log_msg("[tracker] Cannot apply resolved result: stats or risk manager unavailable",
                    "warning")
            return

        trade_id = record.get('trade_id')
        pending = next(
            (
                trade for trade in stats.data.get('pending', [])
                if str(trade.get('id')) == str(trade_id)
            ),
            None,
        )
        if pending is None:
            return

        outcome = str(record.get('outcome', '')).lower()
        if outcome == 'lose':
            outcome = 'loss'
        if outcome not in {'win', 'loss', 'draw'}:
            log_msg(
                f"[tracker] Unsupported result for trade {trade_id}: {outcome}",
                "warning",
            )
            return

        kb_contexts = record.get('kb_contexts', [])
        pnl = record.get('pnl')
        if outcome in {'win', 'loss'} and _knowledge_brain is not None:
            for kb_ctx in kb_contexts:
                try:
                    _knowledge_brain.observe(
                        kb_ctx.get('pattern', 'unknown'),
                        kb_ctx.get('action', 'unknown'),
                        kb_ctx,
                        outcome,
                        source="live",
                    )
                except Exception as error:
                    logging.warning("KB observe from tracker: %s", error)

        stats.record_result(pending['id'], outcome, pending['amount'], pnl=pnl)
        if outcome in {'win', 'loss'}:
            _sim_vec = (pending.get('features') or {}).get('sim_vec') if pending.get('features') else None
            _observe_meta_trade_result(outcome, pnl, kb_contexts, sim_vec=_sim_vec)
        if outcome == 'win':
            risk_mgr.add_win()
        elif outcome == 'loss':
            risk_mgr.add_loss()


def _get_trade_expiry_candles(record):
    iq = _iq_holder.get('iq')
    if iq is None:
        return None
    return call_with_timeout(
        get_candles,
        iq,
        record.get('asset', TRADING_ASSET),
        int(record.get('timeframe', CANDLE_TIME)),
        2,
        timeout=TIMEOUT_GET_CANDLES,
        default=None,
        name="tracker_expiry_candles",
    )


def _observe_meta_trade_result(state, pnl, kb_contexts, sim_vec=None):


    if _meta_brain is None:
        return

    try:
        regime = kb_contexts[0].get('regime') if kb_contexts else None
        _meta_brain.observe_trade_result(state, pnl, regime=regime)
        report = _meta_brain.get_self_awareness_report()
    except Exception as e:
        logging.warning(f"AdaptiveMetaBrain result update failed: {e}")
        return

    log_msg(
        f"   🧬 [Self-Aware] Health={report['health']} | WR20={report['wr_20']}% | "
        f"Strictness={report['global_strictness']}x | DailyPnL=${report['daily_pnl']:+.2f}",
        "trade"
    )


# ============ PATTERN HELPERS ============

# ============ 10. MARKET REGIME, SESSION & RISK TARGET HELPERS ============
def normalize_direction(direction):
    if direction is None:
        return None
    d = str(direction).lower()
    if d in ('call', 'buy', 'up', '1', 'long'):
        return 'call'
    if d in ('put', 'sell', 'down', '-1', 'short'):
        return 'put'
    return None


def is_after_news(df, threshold=NEWS_RANGE_THRESHOLD, lookback=NEWS_LOOKBACK_CANDLES):
    if not NEWS_COOLDOWN_ENABLED:
        return False, 0, -1
    if len(df) < lookback + 3:
        return False, 0, -1
    for i in range(2, 2 + lookback):
        if len(df) < i + 1:
            break
        c = df.iloc[-i]
        if (c['high'] - c['low']) > threshold:
            return True, (c['high'] - c['low']) / PIP_SIZE, i
    return False, 0, -1


def _trend_str(trend, sideways):
    if sideways:
        return "SIDEWAYS"
    if trend == 1:
        return "TANG"
    if trend == -1:
        return "GIAM"
    return "FLAT"


def check_asset_status(iq, force_refresh=False):
    now = time.time()
    if (not force_refresh and _asset_status_cache['status'] is not None
            and (now - _asset_status_cache['timestamp']) < ASSET_CACHE_TTL):
        return _asset_status_cache['status'], True

    status = "UNKNOWN"
    try:
        if _HAS_BROKER_FRAMEWORK and USE_BROKER_FRAMEWORK:
            from brokers.factory import is_asset_available_generic
            result = call_with_timeout(
                is_asset_available_generic, iq, TRADING_ASSET,
                timeout=ASSET_CHECK_TIMEOUT, default=None, name="asset_check")
        else:
            result = call_with_timeout(is_asset_available, iq, TRADING_ASSET,
                                        timeout=ASSET_CHECK_TIMEOUT, default=None,
                                        name="asset_check")
        if result is True:
            status = "OPEN"
        elif result is False:
            status = "CLOSED"
    except Exception as e:
        logging.debug(f"Asset check error: {e}")

    _asset_status_cache['status'] = status
    _asset_status_cache['timestamp'] = now
    return status, False
def _is_weekend_observation(now, asset_status, asset_check_enabled=True):
    return (
        ENABLE_WEEKEND_GUARD
        and now.weekday() >= 5
        and not (asset_check_enabled and asset_status == "OPEN")
    )

def find_nearest_opposite_zone(zone_mgr, price, action, include_middle=True):
    try:
        grid = zone_mgr.get_grid(price)
    except Exception:
        return None

    best_edge = None
    best_any = None
    for v, lbl, zt, _tol in grid:
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        if action == 'call':
            if v <= price + 0.000015:
                continue
            dist = (v - price) / PIP_SIZE
        else:
            if v >= price - 0.000015:
                continue
            dist = (price - v) / PIP_SIZE

        is_edge = _is_edge_label(lbl)
        candidate = (lbl, v, dist, is_edge)

        if is_edge:
            if best_edge is None or dist < best_edge[2]:
                best_edge = candidate
        if include_middle:
            if best_any is None or dist < best_any[2]:
                best_any = candidate

    if best_edge is not None:
        return best_edge
    if include_middle:
        return best_any
    return None
# v8.11: THIN-BODY bypass cho reversal pattern + setup mạnh
_THIN_BODY_REVERSAL_PATTERNS = {
    'Star', 'MornStar', 'EveningStar', 'EveStar', 'Tick8s_Golden', 'VWAP_MeanRev', 'Tick_Absorption', 'Tweezer', 'Pinbar', 'Doji', 'InsideBar', 'SpinningTop', 'InsideCluster',
    'LiquiditySweep', 'Fakey', 'Railway', 'BreakRetest', '3R', '2Rau',
}

def _should_bypass_thin_body(ctx_locals, tick_push_pips,
                              body_ratio=None, body_threshold_ratio=0.65):
    """v8.11: Bypass THIN-BODY khi:
      1. Pattern là reversal-candle vốn có body nhỏ (Tweezer/Pinbar/...)
      2. Setup 4★ + OVERRIDE active (đủ confluence)
      3. Tick push mạnh (>= 0.30p) — momentum thay thế body
      4. Body >= 0.65× threshold (near-miss — chỉ thiếu chút)

    Trả về (bypass: bool, reason: str). Fail-safe False nếu không chắc.
    """
    if not isinstance(ctx_locals, dict):
        return False, ""

    # === Thu thập TẤT CẢ pattern từ mọi key có thể (không dừng sớm) ===
    all_names = set()
    for key in ('agreeing_names', 'pattern_names', 'pa_names',
                'pa_patterns', 'consensus_patterns', 'agreeing_signals'):
        val = ctx_locals.get(key)
        if not val:
            continue
        try:
            if isinstance(val, dict):
                all_names.update(val.keys())
            elif isinstance(val, (list, tuple, set)):
                all_names.update(val)
            elif isinstance(val, str):
                all_names.add(val)
        except (TypeError, AttributeError):
            continue

    # === Lấy override_active an toàn ===
    raw_override = (
        ctx_locals.get('override_active')
        or ctx_locals.get('should_override')
        or ctx_locals.get('override_fired', False)
    )
    # FIX: chấp nhận bool/int, KHÔNG nhầm string "false" thành True
    if isinstance(raw_override, bool):
        override_active = raw_override
    elif isinstance(raw_override, (int, float)):
        override_active = bool(raw_override)
    elif isinstance(raw_override, str):
        override_active = raw_override.strip().lower() in ("1", "true", "yes", "on")
    else:
        override_active = False

    setup_stars = ctx_locals.get('setup_stars', 0)

    # 1. Reversal patterns — check toàn bộ all_names
    if all_names:
        matched = sorted(n for n in all_names if n in _THIN_BODY_REVERSAL_PATTERNS)
        if matched:
            return True, f"reversal_pattern({','.join(matched)})"

    # 2. 4★ + override
    try:
        if int(setup_stars) >= 4 and override_active:
            return True, f"4star_override({setup_stars}*,override=True)"
    except (TypeError, ValueError):
        pass

    # 3. Tick push mạnh
    try:
        if abs(float(tick_push_pips)) >= 0.30:
            return True, f"strong_push({tick_push_pips:+.2f}p)"
    except (TypeError, ValueError):
        pass

    # 4. NEAR-MISS BODY (điều kiện #4 — trước đây thiếu hoàn toàn)
    #    Chỉ kích hoạt khi body_ratio được cung cấp và nằm trong
    #    [0.65×threshold, threshold) — tức gần ngưỡng nhưng chưa đạt.
    if body_ratio is not None and body_threshold_ratio is not None:
        try:
            br = float(body_ratio)
            thr = float(body_threshold_ratio)
            if thr > 0 and br >= thr * 0.65 and br < thr:
                return True, f"near_miss_body({br:.3f}≥{thr*0.65:.3f}×{thr:.3f})"
        except (TypeError, ValueError):
            pass

    return False, ""
def _check_middle_edge_support(zone_mgr, price, action, tol_pips=2.0):
    """Kiểm tra xem target middle zone (z60) có edge zone (z30/z90) gần không.

    Trả True nếu:
      - Có middle zone (z60) theo hướng action, VÀ
      - Có edge zone (z30/z90) trong ±tol_pips quanh middle zone đó.

    Mục đích: chọn R:R threshold chính xác cho middle zone.
    """
    try:
        grid = zone_mgr.get_grid(price)
    except Exception:
        return False

    # Bước 1: tìm middle zone gần nhất theo hướng action
    nearest_middle_price = None
    nearest_middle_dist = None
    for v, lbl, _zt, _tol in grid:
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        if not _is_middle_label(lbl):
            continue
        if action == 'call' and v > price:
            d = (v - price) / PIP_SIZE
        elif action == 'put' and v < price:
            d = (price - v) / PIP_SIZE
        else:
            continue
        if nearest_middle_dist is None or d < nearest_middle_dist:
            nearest_middle_dist = d
            nearest_middle_price = v

    if nearest_middle_price is None:
        return False

    # Bước 2: có edge zone (z30/z90) nào trong ±tol_pips của middle zone?
    for v, lbl, _zt, _tol in grid:
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        if not _is_edge_label(lbl):
            continue
        if abs(v - nearest_middle_price) / PIP_SIZE <= tol_pips:
            return True
    return False
# ============================================================
# v8.7.R3.1: R:R TARGET WITH M15 FALLBACK
# ============================================================

def _find_rr_target_with_fallback(
    zone_mgr,
    zone_mgr_m15,
    price,
    action,
    rr_edge_min,
    rr_middle_min,
    block_check=True,
):
    """
    Tìm target R:R với M15 fallback khi M1 fail.

    - Bước 1: query M1/M5 grid (giống find_nearest_opposite_zone include_middle=True).
              Nếu pass R:R → trả.
    - Bước 2: query M15 grid. Nếu pass R:R **và** không bị M1 zone cản đường
              → trả (source='M15').
    - Bước 3: cả hai fail → trả M1 result (có thể None hoặc fail R:R) để
              caller log lỗi rõ.

    block_check=True: trước khi dùng M15 target, kiểm tra có M1 zone nào
    nằm giữa entry và target M15 không. Nếu có → bỏ M15, trả M1 (fail).
    Lý do: M15 target 3.6 pips nhưng M1 zone 0.6 pips chen giữa → giá có
    thể bị M1 zone chặn trước khi tới M15 target. Đây là rủi ro thực tế
    với TURBO 1 phút.

    Returns: (lbl, value, dist, is_edge, source) where source ∈ {'M1','M15'}
             hoặc None.
    """

    def _query(mgr, source_tag):
        try:
            grid = mgr.get_grid(price)
        except Exception:
            return None
        best_edge = None
        best_any = None
        for v, lbl, zt, _tol in grid:
            try:
                v = float(v)
            except (TypeError, ValueError):
                continue
            if action == 'call':
                if v <= price:
                    continue
                dist = (v - price) / PIP_SIZE
            else:
                if v >= price:
                    continue
                dist = (price - v) / PIP_SIZE
            is_edge = _is_edge_label(lbl)
            # v8.13 FIX: skip aligned zone
            try:
                _pref = get_zone_direction(lbl)
                if _pref == action:
                    continue
            except Exception:
                pass
            candidate = (lbl, v, dist, is_edge, source_tag)
            if is_edge:
                if best_edge is None or dist < best_edge[2]:
                    best_edge = candidate
            if best_any is None or dist < best_any[2]:
                best_any = candidate
        # v8.7.R11: ưu tiên edge zone nếu có (edge = z30/z90, target an toàn hơn)
        return best_edge if best_edge is not None else best_any

    def _passes_rr(cand):
        if cand is None:
            return False
        _, _, dist, is_edge, _ = cand
        threshold = rr_edge_min if is_edge else rr_middle_min
        return dist >= threshold

    def _find_blocking_m1_zone(m15_target_val):
        if not block_check:
            return None
        try:
            grid = zone_mgr.get_grid(price)
        except Exception:
            return None
        down = m15_target_val < price
        blocking = None
        for v, lbl, zt, _tol in grid:
            try:
                v = float(v)
            except (TypeError, ValueError):
                continue
            if down and m15_target_val < v < price:
                d = (price - v) / PIP_SIZE
                if blocking is None or d < blocking[1]:
                    blocking = (lbl, d)
            elif not down and price < v < m15_target_val:
                d = (v - price) / PIP_SIZE
                if blocking is None or d < blocking[1]:
                    blocking = (lbl, d)
        return blocking

    # 1) M1
    m1 = _query(zone_mgr, 'M1')
    if _passes_rr(m1):
        return m1

    # 2) M15 fallback
    if zone_mgr_m15 is not None:
        m15 = _query(zone_mgr_m15, 'M15')
        if _passes_rr(m15):
            blocking = _find_blocking_m1_zone(m15[1])
            if blocking is None:
                try:
                    logging.info(
                        "   ↪️ R:R fallback M15 %s @ %.5f (%.1f pips ≥ %.1f)",
                        m15[0], m15[1], m15[2],
                        rr_edge_min if m15[3] else rr_middle_min,
                    )
                except Exception:
                    pass
                return m15
            try:
                logging.info(
                    "   ⚠️ M15 fallback %s @ %.5f skipped — "
                    "blocked by M1 %s (%.1f pips)",
                    m15[0], m15[1], blocking[0], blocking[1],
                )
            except Exception:
                pass

    # 3) Không cái nào pass → trả M1 (caller tự log lỗi)
    return m1

# ============ MARKET REGIME + SESSION ============
def calculate_atr_simple(df, period=14):
    try:
        if len(df) < period + 1:
            return 0.0
        tr = []
        for i in range(-period, 0):
            h = float(df.iloc[i]['high'])
            l = float(df.iloc[i]['low'])
            pc = float(df.iloc[i - 1]['close'])
            tr.append(max(h - l, abs(h - pc), abs(l - pc)))
        return sum(tr) / len(tr)
    except Exception:
        return 0.0


def _get_compressed_trend_regime(df_m5, trend_m5, trend_m15, vol_ratio):
    if (
        not ENABLE_REGIME_RANGE_SANITY
        or len(df_m5) < REGIME_RANGE_LOOKBACK
        or trend_m5 == 0
        or trend_m5 != trend_m15
    ):
        return None

    window = df_m5.iloc[-REGIME_RANGE_LOOKBACK:]
    recent_range = float(window['high'].max() - window['low'].min())
    avg_atr = calculate_atr_simple(df_m5, REGIME_RANGE_ATR_PERIOD)
    expected_range_for_trend = (
        avg_atr * math.sqrt(REGIME_RANGE_LOOKBACK) * REGIME_RANGE_ATR_SCALE
    )
    if (
        not math.isfinite(recent_range)
        or not math.isfinite(expected_range_for_trend)
        or expected_range_for_trend <= 0
        or recent_range >= expected_range_for_trend
    ):
        return None

    confidence_denominator = (
        expected_range_for_trend * REGIME_RANGE_CONFIDENCE_SCALE
    )
    if confidence_denominator <= 0:
        return None
    wide_prob = max(0.0, min(1.0, recent_range / confidence_denominator))
    return (
        'RANGING_WIDE',
        trend_m5,
        trend_m15,
        vol_ratio,
        round(wide_prob, 2),
    )


def detect_market_regime(df_m5, df_m15, df_m1=None):
    trend_m5, sideways_m5 = trend_369(df_m5, adx_threshold=ADX_THRESHOLD)
    if df_m15 is not None and len(df_m15) >= 50:
        trend_m15, sideways_m15 = trend_369(df_m15)
    else:
        trend_m15, sideways_m15 = 0, True
    
    # ── NEW: Lấy M1 trend để downgrade STRONG_TREND nếu M1 ngược mạnh ──
    trend_m1 = 0
    if df_m1 is not None and len(df_m1) >= 30:
        try:
            trend_m1, _ = trend_369(df_m1)
        except Exception:
            trend_m1 = 0
    
    atr_now = calculate_atr_simple(df_m5, 14)
    atr_long = calculate_atr_simple(df_m5, 50) if len(df_m5) >= 51 else atr_now
    vol_ratio = (atr_now / atr_long) if atr_long > 0 else 1.0
    vol_shock_score = max(0.0, min(1.0, (vol_ratio - 1.5) / 0.8))
    
    if trend_m5 == -1 and trend_m15 == 1:
        conf = max(0.4, 1.0 - vol_shock_score * 0.5)
        return 'PULLBACK_UP', trend_m5, trend_m15, vol_ratio, round(conf, 2)
    if trend_m5 == 1 and trend_m15 == -1:
        conf = max(0.4, 1.0 - vol_shock_score * 0.5)
        return 'PULLBACK_DOWN', trend_m5, trend_m15, vol_ratio, round(conf, 2)
    if vol_shock_score >= 0.65:
        return 'VOLATILE', trend_m5, trend_m15, vol_ratio, round(vol_shock_score, 2)
    
    if not sideways_m5 and trend_m5 == trend_m15 != 0:
        compressed_range_regime = _get_compressed_trend_regime(
            df_m5, trend_m5, trend_m15, vol_ratio
        )
        if compressed_range_regime is not None:
            return compressed_range_regime
        
        # ── NEW GUARD: M5+M15 đồng thuận NHƯNG M1 NGƯỢC → downgrade ──
        # Đây là "M1 pullback" — không phải STRONG_TREND thật
        if trend_m1 != 0 and trend_m1 != trend_m5:
            # M1 ngược M5/M15 → PULLBACK, không STRONG
            pullback_name = 'PULLBACK_UP' if trend_m5 == 1 else 'PULLBACK_DOWN'
            pullback_conf = max(0.5, min(0.75, 1.0 - vol_shock_score * 0.5))
            return pullback_name, trend_m5, trend_m15, vol_ratio, round(pullback_conf, 2)
        
        conf = max(0.5, 1.0 - abs(vol_ratio - 1.1) * 0.3)
        name = 'STRONG_TREND_UP' if trend_m5 == 1 else 'STRONG_TREND_DOWN'
        return name, trend_m5, trend_m15, vol_ratio, round(conf, 2)
    
    if sideways_m5 and sideways_m15:
        wide_prob = max(0.0, min(1.0, (vol_ratio - 1.15) / 0.45))
        if wide_prob >= 0.5:
            return 'RANGING_WIDE', trend_m5, trend_m15, vol_ratio, round(wide_prob, 2)
        return 'RANGING_TIGHT', trend_m5, trend_m15, vol_ratio, round(1.0 - wide_prob, 2)
    return 'MIXED', trend_m5, trend_m15, vol_ratio, 0.45


def detect_session(now=None):
    try:
        if now is None:
            now = datetime.now(timezone.utc)
        now = now.astimezone(timezone.utc)
        h = now.hour
    except Exception:
        return 'UNKNOWN'
    if 0 <= h < 7:   return 'ASIA'
    if 7 <= h < 12:  return 'LONDON'
    if 12 <= h < 16: return 'LONDON_NY_OVERLAP'
    if 16 <= h < 21: return 'NEWYORK'
    return 'LATE_NY'


def session_threshold_adjust(session):
    return {'LONDON_NY_OVERLAP': -1, 'LONDON': 0, 'NEWYORK': 0,
            'ASIA': 0, 'LATE_NY': +1}.get(session, 0)



def _all_zones_are_edges(touched_zones):
    """Trả True nếu tất cả zone chạm đều là edge (z30/z90), không có middle (z60)."""
    if not touched_zones:
        return False
    for lbl, _ltype, _zval in touched_zones:
        if _is_middle_label(lbl):
            return False
    return True


def should_override_filter(agreeing_names, zone_stars, pa_count,
                            consensus_action, regime, session,
                            zone_is_edge=False, touched_zones=None):
    # v8.9.1: yêu cầu >=2 real reversal (không tính continuation/Strat)
    if not ENABLE_OVERRIDE:
        return False, ""
    has_strong = any(n in STRONG_TRUE_REVERSAL_PATTERNS for n in agreeing_names)
    effective_zone = zone_stars if (zone_is_edge or not ENABLE_ZONE_SUBTYPE_AWARENESS) else 0

    real_reversal_count = sum(
        1 for n in agreeing_names
        if n in TRUE_REVERSAL_PATTERNS
        and n not in CONTINUATION_PATTERNS
        and n not in STRAT_REVERSAL_PATTERNS
    )

    if pa_count >= 3 and effective_zone >= 1 and real_reversal_count >= 2:
        return True, f"3+_PA+zone+2reversals ({pa_count}PA+z{effective_zone})"

    if has_strong and effective_zone >= 1 and pa_count >= 2 and real_reversal_count >= 2:
        return True, "strong_reversal+zone+2PA"

    if regime == 'PULLBACK_UP' and consensus_action == 'call' and pa_count >= 2 and effective_zone >= 1:
        return True, f"pullback_up+zone+({pa_count}PA/z{effective_zone})"
    if regime == 'PULLBACK_DOWN' and consensus_action == 'put' and pa_count >= 2 and effective_zone >= 1:
        return True, f"pullback_down+zone+({pa_count}PA/z{effective_zone})"

    if regime in ('STRONG_TREND_UP', 'STRONG_TREND_DOWN') and effective_zone >= 2:
        if touched_zones is None:
            return True, "strong_trend+zone2"
        if _all_zones_are_edges(touched_zones) and real_reversal_count >= 1:
            return True, "strong_trend+zone2_edges+reversal"
        if pa_count >= 2 and has_strong and real_reversal_count >= 2:
            return True, "strong_trend+zone2+strong_reversal"
        return False, ""

    return False, ""

def get_session_block_reason(session, regime, zone_stars, setup_stars,
                              agreeing_names, pa_count):
    if not ENABLE_SESSION_FILTER:
        return ""
    if session == 'ASIA' and not TRADE_ASIA:
        if regime == 'RANGING_TIGHT' and zone_stars >= ASIA_MEAN_REVERSION_MIN_ZONE:
            return ""
        return f"[SESSION] Asia RANGING_TIGHT + zone{ASIA_MEAN_REVERSION_MIN_ZONE}* only"
    if session == 'LATE_NY' and TRADE_LATE_NY:
        has_strong = any(n in STRONG_TRUE_REVERSAL_PATTERNS for n in agreeing_names)
        if has_strong and setup_stars >= LATE_NY_MIN_SETUP:
            return ""
        return f"[SESSION] Late NY strong_reversal + {LATE_NY_MIN_SETUP}* only"
    return ""


# ============ 17 PA PATTERNS + MORNING/EVENING STAR + 3 SOLDIERS ============

# ============ 11. PRICE ACTION & SMC PATTERN SCANNERS ============
def pattern_morning_evening_star(df):
    if len(df) < 3: return 0
    try:
        c1, c2, c3 = df.iloc[-3], df.iloc[-2], df.iloc[-1]
        c1_o, c1_c = float(c1['open']), float(c1['close'])
        c2_o, c2_c = float(c2['open']), float(c2['close'])
        c2_high = float(c2['high'])       # ▼ THÊM
        c2_low  = float(c2['low'])        # ▼ THÊM
        c3_o, c3_c = float(c3['open']), float(c3['close'])
    except (KeyError, TypeError, ValueError): return 0

    c1_body = abs(c1_c - c1_o); c2_body = abs(c2_c - c2_o); c3_body = abs(c3_c - c3_o)
    if c1_body <= 0 or c3_body <= 0: return 0

    c1_mid = (c1_o + c1_c) / 2
    c1_body_top = max(c1_o, c1_c)         # ▼ THÊM
    c1_body_bot = min(c1_o, c1_c)         # ▼ THÊM

    if (c1_c < c1_o and c2_body < c1_body * 0.5 and c3_c > c3_o
            and c3_body > c1_body * 0.6 and c3_c > c1_mid
            and c2_high <= c1_body_bot + 0.0001):       # ▼ THÊM gap check
        return 1

    if (c1_c > c1_o and c2_body < c1_body * 0.5 and c3_c < c3_o
            and c3_body > c1_body * 0.6 and c3_c < c1_mid
            and c2_low >= c1_body_top - 0.0001):        # ▼ THÊM gap check
        return -1
    return 0

def pattern_three_soldiers(df):
    if len(df) < 3: return 0
    try:
        candles = [df.iloc[-3], df.iloc[-2], df.iloc[-1]]
        bodies, dirs = [], []
        for c in candles:
            o, cl = float(c['open']), float(c['close'])
            h, l = float(c['high']), float(c['low'])
            rng = h - l
            if rng <= 0: return 0
            bodies.append(abs(cl - o) / rng)
            dirs.append(1 if cl > o else -1 if cl < o else 0)
    except (KeyError, TypeError, ValueError): return 0
    if not (dirs[0] == dirs[1] == dirs[2] != 0): return 0
    if not all(b >= 0.60 for b in bodies): return 0
    if dirs[0] == 1:
        if (float(candles[1]['close']) > float(candles[0]['close'])
                and float(candles[2]['close']) > float(candles[1]['close'])): return 1
    else:
        if (float(candles[1]['close']) < float(candles[0]['close'])
                and float(candles[2]['close']) < float(candles[1]['close'])): return -1
    return 0

def pattern_tweezer(df, tol=0.00005):
    if len(df) < 2: return 0
    try:
        c1, c2 = df.iloc[-2], df.iloc[-1]
        c1_h, c1_l = float(c1['high']), float(c1['low'])
        c2_h, c2_l = float(c2['high']), float(c2['low'])
        c1_o, c1_c = float(c1['open']), float(c1['close'])
        c2_o, c2_c = float(c2['open']), float(c2['close'])
    except (KeyError, TypeError, ValueError): return 0
    if (abs(c1_l - c2_l) <= tol and c1_c < c1_o and c2_c > c2_o): return 1
    if (abs(c1_h - c2_h) <= tol and c1_c > c1_o and c2_c < c2_o): return -1
    return 0

def pattern_marubozu(df):
    try:
        c = df.iloc[-1]
        o, cl = float(c['open']), float(c['close'])
        h, l = float(c['high']), float(c['low'])
    except (KeyError, TypeError, ValueError): return 0
    rng = h - l
    if rng <= 0: return 0
    body = abs(cl - o)
    if body / rng < MARUBOZU_MIN_BODY_RATIO: return 0
    upper = h - max(o, cl); lower = min(o, cl) - l
    if (upper / rng > MARUBOZU_MAX_WICK_RATIO
            or lower / rng > MARUBOZU_MAX_WICK_RATIO): return 0
    return 1 if cl > o else (-1 if cl < o else 0)

def pattern_momentum(df):
    try:
        c = df.iloc[-1]
        o, cl = float(c['open']), float(c['close'])
        h, l = float(c['high']), float(c['low'])
    except (KeyError, TypeError, ValueError):
        return 0
    rng = h - l
    if rng <= 0:
        return 0
    body = abs(cl - o)
    if body < MOMENTUM_PA_MIN_BODY_PIPS * PIP_SIZE:
        return 0
    if body / rng < MOMENTUM_PA_MIN_BODY_RATIO:
        return 0
    return 1 if cl > o else (-1 if cl < o else 0)

def pattern_piercing_darkcloud(df):
    if len(df) < 2: return 0
    try:
        c1, c2 = df.iloc[-2], df.iloc[-1]
        c1_o, c1_c = float(c1['open']), float(c1['close'])
        c2_o, c2_c = float(c2['open']), float(c2['close'])
    except (KeyError, TypeError, ValueError): return 0
    c1_mid = (c1_o + c1_c) / 2
    c1_body = abs(c1_c - c1_o); c2_body = abs(c2_c - c2_o)
    if c1_body <= 0 or c2_body <= 0: return 0
    if (c1_c < c1_o and c2_c > c2_o and c2_o < c1_c and c2_c > c1_mid
            and c2_c < c1_o and c2_body > c1_body * 0.5): return 1
    if (c1_c > c1_o and c2_c < c2_o and c2_o > c1_c and c2_c < c1_mid
            and c2_c > c1_o and c2_body > c1_body * 0.5): return -1
    return 0

def pattern_belt_hold(df):
    try:
        c = df.iloc[-1]
        o, cl = float(c['open']), float(c['close'])
        h, l = float(c['high']), float(c['low'])
    except (KeyError, TypeError, ValueError): return 0
    rng = h - l
    if rng <= 0: return 0
    body = abs(cl - o)
    if body / rng < 0.70: return 0
    lower_wick = min(o, cl) - l; upper_wick = h - max(o, cl)
    if (cl > o and lower_wick / rng < 0.05 and upper_wick / rng < 0.20): return 1
    if (cl < o and upper_wick / rng < 0.05 and lower_wick / rng < 0.20): return -1
    return 0

def pattern_three_inside(df):
    if len(df) < 3: return 0
    try:
        c1, c2, c3 = df.iloc[-3], df.iloc[-2], df.iloc[-1]
        c1_o, c1_c = float(c1['open']), float(c1['close'])
        c1_h, c1_l = float(c1['high']), float(c1['low'])
        c2_c = float(c2['close']); c2_o = float(c2['open'])
        c2_h = float(c2['high']); c2_l = float(c2['low'])
        c3_o, c3_c = float(c3['open']), float(c3['close'])
    except (KeyError, TypeError, ValueError): return 0
    if not (c2_h <= c1_h and c2_l >= c1_l): return 0
    if (c1_c < c1_o and c2_c > c2_o and c3_c > c3_o and c3_c > c1_o): return 1
    if (c1_c > c1_o and c2_c < c2_o and c3_c < c3_o and c3_c < c1_o): return -1
    return 0

def pattern_tasuki_gap(df):
    if len(df) < 3: return 0
    try:
        c1, c2, c3 = df.iloc[-3], df.iloc[-2], df.iloc[-1]
        c1_o, c1_c = float(c1['open']), float(c1['close'])
        c1_h = float(c1['high']); c1_l = float(c1['low'])
        c2_o, c2_c = float(c2['open']), float(c2['close'])
        c2_h = float(c2['high']); c2_l = float(c2['low'])
        c3_o, c3_c = float(c3['open']), float(c3['close'])
    except (KeyError, TypeError, ValueError): return 0
    if c1_c == c1_o: return 0
    if (c1_c > c1_o and c2_c > c2_o and c2_l > c1_h and c3_c < c3_o
            and c2_o < c3_o < c2_c and c3_c > c1_h): return 1
    if (c1_c < c1_o and c2_c < c2_o and c2_h < c1_l and c3_c > c3_o
            and c2_o > c3_o > c2_c and c3_c < c1_l): return -1
    return 0



# ============ v8.9: SMART MONEY CONCEPTS (FVG + ORDERBLOCK + COMPRESSION) ============
def pattern_fvg_pullback_fast(df, min_gap_pips=0.35, lookback=8):
    try:
        if df is None or len(df) < lookback + 3:
            return 0
        sub = df.iloc[-(lookback + 3):]
        o = sub['open'].to_numpy(dtype=float)
        h = sub['high'].to_numpy(dtype=float)
        l = sub['low'].to_numpy(dtype=float)
        c = sub['close'].to_numpy(dtype=float)
        min_gap = min_gap_pips * PIP_SIZE

        cur_o, cur_h, cur_l, cur_c = float(o[-1]), float(h[-1]), float(l[-1]), float(c[-1])
        cur_rng = max(cur_h - cur_l, 1e-9)
        cur_body = abs(cur_c - cur_o)
        # Bắt buộc nến hiện tại phải có thân thực >= 0.35 pip (loại bỏ Doji/rút râu)
        if cur_body < 0.35 * PIP_SIZE:
            return 0

        cur_uw = cur_h - max(cur_o, cur_c)
        cur_lw = min(cur_o, cur_c) - cur_l

        for idx in range(len(o) - 2, 1, -1):
            # Bullish FVG: low[idx] > high[idx-2]
            gap_up = l[idx] - h[idx - 2]
            if gap_up >= min_gap:
                fvg_top, fvg_bot = l[idx], h[idx - 2]
                # Kiểm tra FVG chưa bị đóng cửa phá thủng ở các nến giữa
                if idx + 1 <= len(o) - 2 and (c[idx + 1 : len(o) - 1] < fvg_bot).any():
                    continue
                if (
                    cur_l <= fvg_top
                    and cur_c >= fvg_bot
                    and cur_c > cur_o
                    and cur_c >= fvg_top
                    and (cur_uw / cur_rng) <= 0.35
                ):
                    return 1

            # Bearish FVG: high[idx] < low[idx-2]
            gap_dn = l[idx - 2] - h[idx]
            if gap_dn >= min_gap:
                fvg_top, fvg_bot = l[idx - 2], h[idx]
                # Kiểm tra FVG chưa bị đóng cửa phá thủng ở các nến giữa
                if idx + 1 <= len(o) - 2 and (c[idx + 1 : len(o) - 1] > fvg_top).any():
                    continue
                if (
                    cur_h >= fvg_bot
                    and cur_c <= fvg_top
                    and cur_c < cur_o
                    and cur_c <= fvg_bot
                    and (cur_lw / cur_rng) <= 0.35
                ):
                    return -1
        return 0
    except Exception:
        return 0


def pattern_orderblock_fast(df, lookback=12):
    try:
        if df is None or len(df) < lookback + 15:
            return 0
        atr = calculate_atr_simple(df, 14)
        if atr <= 0:
            return 0
        sub = df.iloc[-(lookback + 2):]
        o = sub['open'].to_numpy(dtype=float)
        h = sub['high'].to_numpy(dtype=float)
        l = sub['low'].to_numpy(dtype=float)
        c = sub['close'].to_numpy(dtype=float)
        cur_o, cur_h, cur_l, cur_c = float(o[-1]), float(h[-1]), float(l[-1]), float(c[-1])

        for idx in range(len(o) - 3, 0, -1):
            # Bullish OrderBlock: nến đỏ [idx] ngay trước nến đẩy tăng mạnh [idx+1] (>1.2 ATR)
            if c[idx] < o[idx] and (c[idx + 1] - o[idx + 1]) >= atr * 1.2:
                ob_top, ob_bot = h[idx], l[idx]
                if cur_l <= ob_top and cur_c >= ob_bot and cur_c > cur_o:
                    return 1
            # Bearish OrderBlock: nến xanh [idx] ngay trước nến đẩy giảm mạnh [idx+1] (>1.2 ATR)
            if c[idx] > o[idx] and (o[idx + 1] - c[idx + 1]) >= atr * 1.2:
                ob_top, ob_bot = h[idx], l[idx]
                if cur_h >= ob_bot and cur_c <= ob_top and cur_c < cur_o:
                    return -1
        return 0
    except Exception:
        return 0


def pattern_compression_breakout_fast(df, min_break_pips=0.3):
    try:
        if df is None or len(df) < 20:
            return 0
        atr = calculate_atr_simple(df, 14)
        if atr <= 0:
            return 0
        sub = df.iloc[-4:]
        o = sub['open'].to_numpy(dtype=float)
        h = sub['high'].to_numpy(dtype=float)
        l = sub['low'].to_numpy(dtype=float)
        c = sub['close'].to_numpy(dtype=float)
        if not ((h[:3] - l[:3]) <= atr * 0.65).all():
            return 0
        box_high, box_low = float(h[:3].max()), float(l[:3].min())
        if (box_high - box_low) > atr * 1.35:
            return 0
        cur_o, cur_h, cur_l, cur_c = float(o[-1]), float(h[-1]), float(l[-1]), float(c[-1])
        cur_rng = cur_h - cur_l
        if cur_rng < atr * 1.15 or (abs(cur_c - cur_o) / max(cur_rng, 1e-9)) < 0.65:
            return 0
        margin = min_break_pips * PIP_SIZE
        if cur_c > cur_o and cur_c >= box_high + margin:
            return 1
        if cur_c < cur_o and cur_c <= box_low - margin:
            return -1
        return 0
    except Exception:
        return 0


def scan_all_pa_patterns(df, tweezer_tol=0.00005, strat_target_pips=1.2):
    results = {}
    log_candle_metrics(df)

    try:
        mapping = [
            ('2Rau', pattern_2_rau_nguoc(df)),
            ('3R', pattern_3R(df)),
            ('Pinbar', pattern_pinbar(df)),
            ('Engulfing', pattern_engulfing(df)),
            ('Star', pattern_star(df)),
            ('InsideBar', pattern_inside_bar(df)),
            ('Doji', pattern_doji(df)),
            ('Railway', pattern_railway(df)),
            ('Mau-M', pattern_M(df)),
            ('MornStar', pattern_morning_evening_star(df)),
            ('3Soldiers', pattern_three_soldiers(df)),
            ('Tweezer', pattern_tweezer(df, tol=tweezer_tol)),
            ('Marubozu', pattern_marubozu(df)),
            ('Piercing', pattern_piercing_darkcloud(df)),
            ('BeltHold', pattern_belt_hold(df)),
            ('3Inside', pattern_three_inside(df)),
            ('Tasuki', pattern_tasuki_gap(df)),
            ('SpinningTop', pattern_spinning_top(df)), # ĐÃ THÊM VÀO
            # Các pattern mới
            ('LiquiditySweep', pattern_liquidity_sweep_pinbar(df)),
            ('3BarExhaustion', pattern_3bar_exhaustion(df)),
            ('ThreeLineStrike', pattern_three_line_strike(df)),
            ('ThreeMethods', pattern_three_methods(df)),
            ('Fakey', pattern_fakey(df)),
            ('InsideCluster', pattern_inside_bar_cluster(df)),
            ('CompressionBreakout', pattern_compression_breakout_fast(df)),
            ('OrderBlock', pattern_orderblock_fast(df)),
            ('FVG_Pullback', pattern_fvg_pullback_fast(df)),
        ]
        if ENABLE_MOMENTUM_PA_PATTERN:
            mapping.append(('Momentum', pattern_momentum(df)))
    except Exception as e:
        logging.error(f"scan_all_pa_patterns: {e}")
        return results
        
    for name, sig in mapping:
        if sig == 1:
            results[name] = 'call'
        elif sig == -1:
            results[name] = 'put'
        elif sig == 999:
            results[name] = 'neutral'
            logging.info(f"⛔ {name} detected Indecision/Coiling -> Neutral")

    strat_match = match_strat_template(df, min_target_pips=strat_target_pips)
    if strat_match:
        results[strat_match['name']] = strat_match['direction']

    try:
        if df is not None and len(df) >= 50:
            _atr_tb = calculate_atr_simple(df, 14) / PIP_SIZE
            _e20_tb = float(df['close'].ewm(span=20, adjust=False).mean().iloc[-1])
            _e50_tb = float(df['close'].ewm(span=50, adjust=False).mean().iloc[-1])
            _prev_t8 = globals().get('_prev_candle_tick_8s') or {}
            _raw_push_tb = 0.0
            if isinstance(_prev_t8, dict) and _prev_t8.get('available'):
                _p_val = float(_prev_t8.get('aligned_push_pips', 0.0) or 0.0)
                _last_up = float(df['close'].iloc[-1]) >= float(df['open'].iloc[-1])
                _raw_push_tb = _p_val if _last_up else -_p_val
            _t8_dict_tb = {
                'push': _raw_push_tb,
                'vel': float(_prev_t8.get('velocity_ratio', 1.0) or 1.0),
                'rej': float(_prev_t8.get('close_rejection_pips', 0.0) or 0.0),
                'surge': bool(_prev_t8.get('is_surging', False)),
            }
            _c_list = df.iloc[-12:].to_dict('records')
            for _offset, _bdir, _bsince in ((0, None, 0), (1, 'CALL', 1), (1, 'PUT', 1), (2, 'CALL', 2), (2, 'PUT', 2)):
                _end_idx = len(_c_list) - 1 - _offset
                if _end_idx < 5:
                    continue
                _box_win = _c_list[_end_idx - 5 : _end_idx]
                _bh = max(float(x['high']) for x in _box_win)
                _bl = min(float(x['low']) for x in _box_win)
                _bp = (_bh - _bl) / PIP_SIZE
                if 0.9 <= _bp <= max(3.0, min(5.2, _atr_tb * 2.2)):
                    _bstate = {
                        'active': True,
                        'box_high': _bh,
                        'box_low': _bl,
                        'box_pips': _bp,
                        'breakout_dir': _bdir,
                        'bars_since_break': _bsince,
                    }
                    _tb_sig = detect_tightbox_break_retest(
                        candles_m1=_c_list,
                        atr_pips=_atr_tb,
                        box_state=_bstate,
                        tick_8s=_t8_dict_tb,
                        ema20=_e20_tb,
                        ema50=_e50_tb,
                        pip_size=PIP_SIZE,
                    )
                    if _tb_sig.matched and _tb_sig.direction in ('CALL', 'PUT'):
                        results['TightBox_BreakRetest'] = _tb_sig.direction.lower()
                        logging.info(f"📦 [TightBox_BreakRetest] {_tb_sig.mode} -> {_tb_sig.direction} ({_tb_sig.reason})")
                        break
    except Exception as _tb_pat_err:
        logging.debug(f"[TightBox_BreakRetest] scan error: {_tb_pat_err}")

    if globals().get("PRO_FAST_MODE", False):
        results = {k: v for k, v in results.items() if k in PRO_FAST_CORE_PATTERNS}
    return results


def _format_pa_pattern_summary(pa_patterns):
    parts = []
    for name, direction in pa_patterns.items():
        tag = "(neutral)" if name in NO_VOTE_PATTERNS else ""
        parts.append(f"{name}->{direction.upper()}{tag}")
    return ", ".join(parts) if parts else "no pattern"


def _validate_price_candle(price_validator, candle, tolerance_pips):
    try:
        return price_validator.is_candle_valid(candle, tolerance_pips)
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        return False, f"validator error ({type(exc).__name__}): {exc}"


_PA_REVERSAL_NEEDS_CONTEXT = {
    'Pinbar', 'Engulfing', 'Star', 'MornStar',
    'BeltHold', '3Inside', 'Tweezer',
}


def _needs_369_context(agreeing_names):
    return any(name in _PA_REVERSAL_NEEDS_CONTEXT for name in agreeing_names)


def _has_369_or_edge_context(
    agreeing_signals,
    touched_zones,
    setup_stars,
    pa_effective_count=0,
    near_zones=None,
    last_close=None,
):
    has_369 = any(signal[2] == '369' for signal in agreeing_signals)
    if has_369:
        return True, "369_present"

    edge_label = next(
        (
            str(label)
            for label, _timeframe, _value in touched_zones
            if _is_edge_label(label)
        ),
        None,
    )
    if edge_label:
        return True, f"touch_edge({edge_label})"

    if pa_effective_count >= 2:
        return True, f"multi_pa({pa_effective_count})"
    # v8.11 FIX: agreeing_signals là list of tuples (name, direction, source)
    strong_solo = {'Marubozu', 'MornStar', 'Star', 'Engulfing', 'BeltHold'}
    if any(signal[0] in strong_solo for signal in agreeing_signals):
        return True, "strong_solo"
    if last_close is not None:
        for label, _timeframe, level in near_zones or ():
            if not _is_edge_label(label):
                continue
            distance_pips = abs(float(last_close) - float(level)) / PIP_SIZE
            if distance_pips <= PA_369_CONTEXT_NEAR_EDGE_PIPS:
                return True, f"near_edge({label}@{distance_pips:.1f}p)"

    if setup_stars >= PA_369_CONTEXT_MIN_SETUP_STARS:
        return True, f"strong_setup({setup_stars}★)"

    return False, "no_context"


# ============ MAIN ============

# ============ v8.7.R8: M15 HIGH SOFT OVERRIDE ============

# ============ 12. STRUCTURE, M1 CONFIRMATION & AI FEATURE EXTRACTION ============
def _should_soft_override_m15_high(setup_stars, required, regime_conf):
    """Trả True nếu setup đủ mạnh + regime confidence thấp → cho phép counter-M15."""
    return (
        ENABLE_M15_HIGH_SOFT_OVERRIDE
        and setup_stars >= M15_HIGH_SOFT_OVERRIDE_MIN_STARS
        and setup_stars < required
        and regime_conf < M15_HIGH_SOFT_OVERRIDE_MAX_CONFIDENCE
    )


def _normalize_m5_zone_states(zone_m5_data):
    """Chỉ trích xuất m5_zones và trạng thái phá vỡ/chuyển vai trò (broken_down, broken_up)."""
    if not isinstance(zone_m5_data, dict):
        return {"zones": [], "broken_down": False, "broken_up": False, "reason": ""}

    reason = str(zone_m5_data.get("reason") or "")
    state = str(zone_m5_data.get("state") or "").upper()
    raw_zones = (
        list(zone_m5_data.get("touched_zones") or [])
        + list(zone_m5_data.get("near_zones") or [])
    )
    m5_zones = [
        {"label": lbl, "type": zt, "price": float(val)}
        for lbl, zt, val in raw_zones
        if val is not None
    ]

    broken_down = (
        "BREAKOUT DOWN" in reason.upper()
        or "BROKEN_DOWN" in state
        or "WAIT_RETEST_DOWN" in state
    )
    broken_up = (
        "BREAKOUT UP" in reason.upper()
        or "BROKEN_UP" in state
        or "WAIT_RETEST_UP" in state
    )
    return {
        "zones": m5_zones,
        "broken_down": broken_down,
        "broken_up": broken_up,
        "reason": reason,
    }


def _check_m1_retest_and_confirmation(
    df_m1,
    zone_m1_data,
    market_structure_data,
    consensus_action,
    agreeing_names,
    pa_effective_count,
    brain_mode="default",
):
    """M1 chịu trách nhiệm:
    1) m1_retest: chạm/retest lại vùng vừa phá hoặc biên zone trên M1 (nới lỏng theo bộ não).
    2) m1_confirmation: mẫu PA hợp lệ trên M1 + nến đóng/xác nhận đúng hướng -> cộng sao/điểm.
    """
    m1_struct = (
        market_structure_data.get("M1", {})
        if isinstance(market_structure_data, dict)
        else {}
    )
    struct_event = str(m1_struct.get("structure_event") or "").upper()
    struct_retest = str(m1_struct.get("structure_retest") or "").upper()

    z_info = zone_m1_data if isinstance(zone_m1_data, dict) else {}
    z_event = z_info.get("zone_event") or {}
    z_event_type = str(z_event.get("type") or "").lower()
    z_state = str(z_info.get("state") or "").upper()

    # 1. Kiểm tra M1 retest
    retest_by_event = z_event_type in {"retest", "false_breakout"} or "RETEST" in z_state
    retest_by_structure = (
        (consensus_action == "call" and ("BULLISH" in struct_event or "BULLISH" in struct_retest))
        or (consensus_action == "put" and ("BEARISH" in struct_event or "BEARISH" in struct_retest))
    )
    # Nới lỏng chạm biên hợp lệ trên M1 tùy "bộ não" đang chạy
    relaxed_edge_touch = bool(
        z_info.get("at_m1_zone") or z_info.get("near_m1_zone") or z_info.get("touched_zones")
    ) and brain_mode in {"pro_fast", "aggressive", "relaxed"}

    m1_retest = bool(retest_by_event or retest_by_structure or relaxed_edge_touch)

    # 2. Kiểm tra M1 confirmation (PA hợp lệ + nến đóng xác nhận theo hướng tín hiệu)
    last_c = df_m1.iloc[-1]
    c_open = float(last_c["open"])
    c_high = float(last_c["high"])
    c_low = float(last_c["low"])
    c_close = float(last_c["close"])
    c_rng = max(c_high - c_low, 1e-9)
    c_body = abs(c_close - c_open)
    body_ratio = c_body / c_rng

    candle_closed_aligned = (
        (consensus_action == "call" and c_close > c_open and body_ratio >= 0.45)
        or (consensus_action == "put" and c_close < c_open and body_ratio >= 0.45)
    )
    valid_pa_present = (
        pa_effective_count >= 1
        or any(n in TRUE_REVERSAL_PATTERNS or n in CONTINUATION_PATTERNS or n == "BreakRetest" for n in agreeing_names)
    )
    m1_confirmation = bool(candle_closed_aligned and valid_pa_present)

    bonus_stars = 1 if (m1_retest and m1_confirmation) else 0

    return {
        "m1_retest": m1_retest,
        "m1_confirmation": m1_confirmation,
        "bonus_stars": bonus_stars,
        "detail": (
            f"m1_retest={m1_retest} (ev={retest_by_event}, struct={retest_by_structure}, "
            f"edge_loose={relaxed_edge_touch}) | m1_conf={m1_confirmation} "
            f"(close_ok={candle_closed_aligned}, pa_ok={valid_pa_present}, +{bonus_stars}★)"
        ),
    }




# ============ v8.10: SIMILARITY 10D FEATURES HELPER ============
def _compute_sim_features(df, last, atr_params, zone, m5_strength, m15_strength, tick_info=None,
                          df_m15=None, news_distance_min=None):
    """Build đầy đủ 16D features cho SimilarityBrain v2."""
    import math as _m
    _PIP = PIP_SIZE if "PIP_SIZE" in globals() else 0.0001

    # === 10 features cũ (RESTORED) ===
    try:
        o = float(last["open"]); c = float(last["close"])
        h = float(last["high"]); l = float(last["low"])
        rng = max(h - l, 1e-9)
        body_ratio = abs(c - o) / rng
        wick_ratio = (min(o, c) - l) / rng
    except Exception:
        c = 0.0; body_ratio = 0.5; wick_ratio = 0.3

    # dist_to_zone_pips
    min_dist = 2.0
    try:
        near_z = zone.get("near_zones", []) if isinstance(zone, dict) else []
        dists = [abs(c - float(zv)) / _PIP for _lbl, _t, zv in near_z]
        if dists:
            min_dist = min(dists)
            if min_dist >= 100:
                min_dist = 2.0
    except Exception:
        pass

    # rr_pips
    try:
        rr = float(atr_params.get("min_rr_edge_pips", 1.2))
    except Exception:
        rr = 1.2

    # RSI
    rsi = 50.0
    try:
        closes = df["close"].to_numpy(dtype=float)
        if len(closes) >= 15:
            deltas = closes[-14:] - closes[-15:-1]
            gains = float(deltas[deltas > 0].sum()) / 14.0
            losses = float(-deltas[deltas < 0].sum()) / 14.0
            rsi = 100.0 if losses < 1e-9 else 100.0 - 100.0 / (1.0 + gains / losses)
    except Exception:
        pass

    # ma_dist_atr
    ma_dist = 0.0
    try:
        closes = df["close"].to_numpy(dtype=float)
        atr_raw_f = float(atr_params.get("atr_raw") or 0.0)
        if len(closes) >= 20 and atr_raw_f > 0:
            ma_dist = (closes[-1] - closes[-20:].mean()) / atr_raw_f
    except Exception:
        pass

    # tick_push
    tick_push = 0.0
    try:
        if isinstance(tick_info, dict) and tick_info.get("available"):
            tick_push = float(tick_info.get("aligned_push_pips", 0.0))
    except Exception:
        pass

    def _safe(v, default=0.0):
        try:
            fv = float(v)
            return fv if _m.isfinite(fv) else default
        except (TypeError, ValueError):
            return default

    # === NEW v2: 6 features ===

    # 11. spread_pips - caller truyền, hoặc fallback
    spread_pips = 0.8  # typical EURUSD
    try:
        if isinstance(tick_info, dict) and "spread_pips" in tick_info:
            spread_pips = float(tick_info["spread_pips"])
    except (TypeError, ValueError):
        pass

    # 12-13. hour_sin, hour_cos
    now = datetime.now(timezone.utc)
    hour_angle = 2.0 * _m.pi * (now.hour + now.minute / 60.0) / 24.0
    hour_sin = _m.sin(hour_angle)
    hour_cos = _m.cos(hour_angle)

    # 14. recent_streak - auto-inject từ _similarity_brain
    recent_streak = 0
    pass

    # 15. atr_ratio_m15_m1
    atr_ratio = 1.5  # default
    try:
        atr_m1 = float(atr_params.get("atr_pips", 1.5))
        if df_m15 is not None and len(df_m15) >= 15:
            atr_m15 = calculate_atr_simple(df_m15, 14) / _PIP
            if atr_m1 > 0:
                atr_ratio = atr_m15 / atr_m1
    except (TypeError, ValueError, AttributeError):
        pass

    # 16. news_distance_min - caller truyền, hoặc default
    if news_distance_min is None:
        news_distance_min = 999.0  # none expected
    try:
        news_distance_min = float(news_distance_min)
    except (TypeError, ValueError):
        news_distance_min = 999.0

    def _safe(v, default=0.0):
        try:
            fv = float(v)
            return fv if _m.isfinite(fv) else default
        except (TypeError, ValueError):
            return default

    return {
        # 10 existing
        "atr_pips": _safe(atr_params.get("atr_pips"), 1.0),
        "body_ratio": round(_safe(body_ratio, 0.5), 4),
        "wick_ratio": round(_safe(wick_ratio, 0.3), 4),
        "dist_to_zone_pips": round(min_dist, 4),
        "rr_pips": rr,
        "rsi": round(rsi, 2),
        "ma_dist_atr": round(ma_dist, 4),
        "m5_atr_norm": _safe(m5_strength, 0.5),
        "m15_atr_norm": _safe(m15_strength, 0.5),
        "tick_push_8s": round(tick_push, 4),
        # 6 new v2
        "spread_pips": round(spread_pips, 2),
        "hour_sin": round(hour_sin, 4),
        "hour_cos": round(hour_cos, 4),
        "recent_streak": float(recent_streak),
        "atr_ratio_m15_m1": round(atr_ratio, 3),
        "news_distance_min": round(news_distance_min, 1),
    }


# ============ 13. MAIN APPLICATION: INITIALIZATION & STARTUP ============
def _bootstrap_seed_logs():
    """Tự động bung dữ liệu bộ não đã huấn luyện từ gói đóng gói (PyInstaller/Nuitka) ra thư mục logs/ nếu chưa có."""
    import shutil
    seed_dir = Path(getattr(sys, "_MEIPASS", Path.cwd())) / "seed_logs"
    if not seed_dir.exists() or not seed_dir.is_dir():
        return
    target_dir = Path("logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    for src_file in seed_dir.iterdir():
        if src_file.is_file():
            dst_file = target_dir / src_file.name
            if not dst_file.exists():
                try:
                    shutil.copy2(src_file, dst_file)
                except Exception:
                    pass

def _read_live_market_instinct(df_m1, atr_pips: float, pip_size: float = 0.0001) -> dict:
    """Đọc vị tính cách thị trường tức thời trên 12 nến M1 gần nhất để tự động điều chỉnh chiến thuật."""
    try:
        if df_m1 is None or len(df_m1) < 13:
            return {"mode": "BALANCED", "bias": None, "detail": "insufficient_bars"}
        w = df_m1.iloc[-12:]
        o = w["open"].to_numpy(dtype=float)
        h = w["high"].to_numpy(dtype=float)
        l = w["low"].to_numpy(dtype=float)
        c = w["close"].to_numpy(dtype=float)

        dirs = [1 if ci > oi else (-1 if ci < oi else 0) for oi, ci in zip(o, c)]
        flips = sum(1 for i in range(1, len(dirs)) if dirs[i] != 0 and dirs[i - 1] != 0 and dirs[i] != dirs[i - 1])
        net_move_pips = (c[-1] - o[0]) / pip_size
        tot_span_pips = (float(h.max()) - float(l.min())) / pip_size
        atr_safe = max(float(atr_pips or 1.0), 0.25)

        # 1. Sóng Bứt phá (BREAKOUT_WAVE): Giá chạy một mạch >= 1.8x ATR và ít đảo màu (flips <= 5)
        if abs(net_move_pips) >= atr_safe * 1.8 and flips <= 5:
            b_dir = "call" if net_move_pips > 0 else "put"
            return {
                "mode": "BREAKOUT_WAVE",
                "bias": b_dir,
                "detail": f"Sóng bứt phá {b_dir.upper()} (net={net_move_pips:+.1f}p = {abs(net_move_pips)/atr_safe:.1f}x ATR, flips={flips}/11)",
            }

        # 2. Sân khấu Đảo chiều (BOUNCE_ARENA): Giá chạm biên trên/dưới và bật quay đầu liên tục (flips >= 6, span >= 1.5x ATR)
        if flips >= 6 and tot_span_pips >= atr_safe * 1.5:
            mid_px = (float(h.max()) + float(l.min())) / 2.0
            b_dir = "put" if c[-1] >= mid_px else "call"
            return {
                "mode": "BOUNCE_ARENA",
                "bias": b_dir,
                "detail": f"Nhịp bật biên qua lại (flips={flips}/11, span={tot_span_pips:.1f}p) → ưu tiên đảo chiều {b_dir.upper()}",
            }

        # 3. Vùng nhiễu lình xình (CHOP_ZONE)
        return {
            "mode": "CHOP_ZONE",
            "bias": None,
            "detail": f"Biên giằng co hẹp (span={tot_span_pips:.1f}p, flips={flips}/11) → chỉ bắn kèo hội tụ cao",
        }
    except Exception:
        return {"mode": "BALANCED", "bias": None, "detail": "err"}

def _detect_two_sided_wick_turbulence(
    df_m1,
    action: str,
    atr_pips: float,
    zone_is_edge: bool,
    setup_stars: int,
    tick_info_obj: dict | None,
    pip_size: float = 0.0001,
) -> tuple[bool, bool, str]:
    """Phân biệt thị trường nến 2 râu dài thân nhỏ hoặc thân to râu rất dài -> tự động giảm tần suất vào lệnh."""
    try:
        if df_m1 is None or len(df_m1) < 7:
            return True, False, ""

        w6 = df_m1.iloc[-6:]
        wick_ratios = []
        two_sided_cnt = 0
        for _, r in w6.iterrows():
            ro, rh, rl, rc = float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"])
            rr = max(rh - rl, 1e-9)
            ru = (rh - max(ro, rc)) / rr
            rlw = (min(ro, rc) - rl) / rr
            wick_ratios.append(ru + rlw)
            if ru >= 0.25 and rlw >= 0.25:
                two_sided_cnt += 1

        avg_wick_6 = sum(wick_ratios) / len(wick_ratios)
        wick_heavy_env = (avg_wick_6 >= 0.58 or two_sided_cnt >= 3)

        last_c = df_m1.iloc[-1]
        o, h, l, c = float(last_c["open"]), float(last_c["high"]), float(last_c["low"]), float(last_c["close"])
        rng = max(h - l, 1e-9)
        rng_pips = rng / pip_size
        uw_pips = (h - max(o, c)) / pip_size
        lw_pips = (min(o, c) - l) / pip_size
        uw_r = uw_pips / rng_pips
        lw_r = lw_pips / rng_pips
        opp_wick_pips = uw_pips if action == "call" else lw_pips
        atr_safe = max(float(atr_pips or 1.0), 0.25)

        t_golden = (
            isinstance(tick_info_obj, dict)
            and tick_info_obj.get("available")
            and float(tick_info_obj.get("aligned_push_pips", 0.0) or 0.0) >= 0.30
            and float(tick_info_obj.get("close_rejection_pips", 0.0) or 0.0) <= 0.05
        )

        # Trường hợp 1: Nến hiện tại có 2 râu dài thân nhỏ (cả râu trên & dưới >= 26% biên độ)
        if uw_r >= 0.26 and lw_r >= 0.26 and (uw_r + lw_r) >= 0.58:
            if not (zone_is_edge and setup_stars >= 4 and t_golden):
                return False, wick_heavy_env, f"Nến 2 râu dài thân nhỏ (uw={uw_r:.0%}, lw={lw_r:.0%}, body={1-(uw_r+lw_r):.0%}) → giằng co hai đầu, skip"

        # Trường hợp 2: Nến thân to nhưng biên độ giật mạnh và râu rất dài (râu ngược >= 0.45p hoặc tổng 2 râu >= 0.95p)
        if rng_pips >= atr_safe * 1.55 and (opp_wick_pips >= 0.45 or (uw_pips + lw_pips) >= 0.95):
            if not (setup_stars >= 4 and t_golden and opp_wick_pips <= 0.35):
                return False, wick_heavy_env, f"Nến biến động giật râu quá dài (range={rng_pips:.1f}p, uw={uw_pips:.2f}p, lw={lw_pips:.2f}p) → giảm tần suất, skip"

        # Trường hợp 3: Môi trường 6 nến liên tiếp nhiều râu (avg_wick >= 58% hoặc >=3 nến 2 râu) -> chỉ cho bắn sát biên cứng z30/z90 với >= 3★
        if wick_heavy_env:
            if not (zone_is_edge and setup_stars >= 3):
                return False, True, f"Thị trường đang quét râu 2 đầu (avg_wick6={avg_wick_6:.0%}, 2rau={two_sided_cnt}/6) → giảm tần suất, chỉ bắn sát biên z30/z90"
            return True, True, f"Thị trường râu dài (avg_wick6={avg_wick_6:.0%}) nhưng đạt chuẩn sát biên cứng {setup_stars}★"

        return True, False, ""
    except Exception:
        return True, False, ""

def _check_z60_and_candle_body_4rules(
    df_m1,
    action: str,
    zone_mgr_obj,
    tick_info_obj: dict | None,
    pip_size: float = 0.0001,
) -> tuple[bool, int, str]:
    """4 Quy Định Vàng cho đường Vàng z60 & Thân Nến:
    1) z60 Body-Cross >= 50% (thân nến cắt qua z60 phải >= 50% thân và >= 0.50 pip)
    2) z60 Retest Role-Reversal (nến hồi chạm dưới/trên z60 nhưng đóng cửa không vượt lại -> z60 thành cản cứng, +1★ thuận chiều)
    3) Mid-Zone BodyR >= 0.45 (nến kẹt giữa vùng z30/z60/z90 mà thân mỏng < 45% hoặc < 0.35 pip -> SKIP)
    4) z30/z90 Edge-Close Confirmation (tại biên z30/z90, đảo chiều bắt buộc đóng nến xác nhận quay lại trong vùng hoặc rút râu >= 55%)
    """
    try:
        if df_m1 is None or len(df_m1) < 4 or zone_mgr_obj is None:
            return True, 0, ""

        last_c = df_m1.iloc[-1]
        prev_c = df_m1.iloc[-2]
        prev2_c = df_m1.iloc[-3]

        o, h, l, c = float(last_c["open"]), float(last_c["high"]), float(last_c["low"]), float(last_c["close"])
        po, ph, pl, pc = float(prev_c["open"]), float(prev_c["high"]), float(prev_c["low"]), float(prev_c["close"])
        rng = max(h - l, 1e-9)
        body = abs(c - o)
        body_r = body / rng
        body_pips = body / pip_size
        uw_r = (h - max(o, c)) / rng
        lw_r = (min(o, c) - l) / rng

        grid = zone_mgr_obj.get_grid(c)
        z60_val, nearest_edge_val, nearest_edge_lbl = None, None, ""
        min_edge_dist = 999.0
        for v, lbl, _zt, _tol in grid:
            fv = float(v)
            ll = str(lbl).lower()
            if "z60" in ll:
                if z60_val is None or abs(fv - c) < abs(z60_val - c):
                    z60_val = fv
            elif "z30" in ll or "z90" in ll:
                d = abs(fv - c) / pip_size
                if d < min_edge_dist:
                    min_edge_dist = d
                    nearest_edge_val = fv
                    nearest_edge_lbl = str(lbl)

        t_surge = bool(tick_info_obj.get("is_surging", False)) if isinstance(tick_info_obj, dict) else False

        # QUY ĐỊNH 1 & 2: Xử lý quanh đường Vàng z60
        if z60_val is not None:
            # (1) Nến hiện tại cắt ngang qua đường Vàng z60
            crossed_up = (o < z60_val < c)
            crossed_dn = (o > z60_val > c)
            if crossed_up or crossed_dn:
                if body_pips < 0.50 or body_r < 0.55:
                    return False, 0, f"[Z60-RULE1] Nến cắt qua z60@{z60_val:.5f} nhưng thân yếu (body={body_pips:.2f}p < 0.50p, bodyR={body_r:.2f} < 0.55) → cấm đánh breakout giả"
                if (crossed_up and action == "put") or (crossed_dn and action == "call"):
                    return False, 0, f"[Z60-RULE1] Nến thân đặc ({body_pips:.2f}p, bodyR={body_r:.2f}) vừa xuyên dứt khoát z60@{z60_val:.5f} → cấm đánh ngược chiều phá vỡ"
                return True, 1, f"[Z60-RULE1-PASS] Nến thân đặc ({body_pips:.2f}p, bodyR={body_r:.2f}) xuyên chuẩn z60@{z60_val:.5f} → +1★"

            # (2) z60 Retest Role-Reversal: Nến trước đã nằm dưới/trên z60, nến hồi chạm sát z60 nhưng đóng cửa không vượt lại được
            if action == "put" and pc < z60_val and c < z60_val and (z60_val - h) <= 0.35 * pip_size and h >= z60_val - 0.35 * pip_size and c < o and body_r >= 0.45:
                return True, 1, f"[Z60-RULE2-RETEST] z60@{z60_val:.5f} giữ vững vai trò kháng cự trần + nến đỏ xác nhận → +1★ PUT"
            if action == "call" and pc > z60_val and c > z60_val and (l - z60_val) <= 0.35 * pip_size and l <= z60_val + 0.35 * pip_size and c > o and body_r >= 0.45:
                return True, 1, f"[Z60-RULE2-RETEST] z60@{z60_val:.5f} giữ vững vai trò hỗ trợ sàn + nến xanh xác nhận → +1★ CALL"

        # QUY ĐỊNH 3: Mid-Zone Body Rule (Nến nằm giữa khoảng trống, cách cả z60 lẫn biên z30/z90 > 0.7p; miễn trừ nến rút râu đảo chiều >= 50% hoặc Tick đẩy >= 0.20p)
        dist_z60 = abs(c - z60_val) / pip_size if z60_val is not None else 999.0
        t_push_r3 = float(tick_info_obj.get("aligned_push_pips", 0.0) or 0.0) if isinstance(tick_info_obj, dict) and tick_info_obj.get("available") else 0.0
        is_wick_pin_r3 = (action == "call" and lw_r >= 0.50 and c >= o) or (action == "put" and uw_r >= 0.50 and c <= o)
        if dist_z60 > 0.70 and min_edge_dist > 0.70 and not t_surge and not is_wick_pin_r3 and t_push_r3 < 0.20:
            if body_r < 0.45 or body_pips < 0.32:
                return False, 0, f"[MID-BODY-RULE3] Nến kẹt giữa vùng (dist_z60={dist_z60:.1f}p, dist_edge={min_edge_dist:.1f}p) với thân mỏng (bodyR={body_r:.2f} < 0.45, body={body_pips:.2f}p) → đứng ngoài vùng nén"

        # QUY ĐỊNH 4: z30 / z90 Edge-Close Confirmation (Tại biên Xanh Blue z30 / Hồng z90)
        if nearest_edge_val is not None and min_edge_dist <= 0.65:
            # Giá nằm dưới biên (vd thủng xuống dưới z30 như nến 15 trong ảnh) mà đòi bắt đáy CALL:
            if action == "call" and c < nearest_edge_val - 0.05 * pip_size:
                if not (lw_r >= 0.55 and c > o):
                    return False, 0, f"[EDGE-RULE4] Giá ({c:.5f}) đang đóng cửa dưới biên {nearest_edge_lbl}@{nearest_edge_val:.5f} và chưa có nến xanh/rút chân >= 55% → cấm bắt dao rơi CALL"
            # Giá nằm trên biên mà đòi bắt đỉnh PUT:
            if action == "put" and c > nearest_edge_val + 0.05 * pip_size:
                if not (uw_r >= 0.55 and c < o):
                    return False, 0, f"[EDGE-RULE4] Giá ({c:.5f}) đang đóng cửa trên biên {nearest_edge_lbl}@{nearest_edge_val:.5f} và chưa có nến đỏ/râu trên >= 55% → cấm bắt đỉnh non PUT"

        return True, 0, ""
    except Exception:
        return True, 0, ""

def _evaluate_mid_channel_blindspots(
    price: float,
    action: str,
    zone_mgr_obj,
    ema20_val: float,
    tick_info_obj: dict | None,
    micro_res_obj: dict | None,
    has_break_retest: bool,
    pip_size: float = 0.0001,
) -> tuple[bool, str, str]:
    """Tích hợp 2 Cản Tương Lai Z45 (giữa z30<->z60) và Z75 (giữa z60<->z90) vào lưới 5 tầng."""
    try:
        if zone_mgr_obj is None:
            return True, "NONE", ""
        grid = zone_mgr_obj.get_grid(price)
        z30_up, z60_mid, z90_dn = None, None, None
        for v, lbl, _zt, _tol in grid:
            fv = float(v)
            l_low = str(lbl).lower()
            if "z30" in l_low and fv >= price - 3.0 * pip_size:
                if z30_up is None or abs(fv - price) < abs(z30_up - price):
                    z30_up = fv
            elif "z60" in l_low:
                if z60_mid is None or abs(fv - price) < abs(z60_mid - price):
                    z60_mid = fv
            elif "z90" in l_low and fv <= price + 3.0 * pip_size:
                if z90_dn is None or abs(fv - price) < abs(z90_dn - price):
                    z90_dn = fv

        t_push = float(tick_info_obj.get("aligned_push_pips", 0.0) or 0.0) if isinstance(tick_info_obj, dict) and tick_info_obj.get("available") else 0.0
        t_rej  = float(tick_info_obj.get("close_rejection_pips", 0.0) or 0.0) if isinstance(tick_info_obj, dict) and tick_info_obj.get("available") else 0.0
        m_delta = float(micro_res_obj.get("delta_imb", 0.0) or 0.0) if isinstance(micro_res_obj, dict) and micro_res_obj.get("ready") else 0.0

        # ĐIỂM MÙ 1 = CẢN TƯƠNG LAI Z45 (Trung điểm z30 <-> z60)
        if z30_up is not None and z60_mid is not None and z60_mid < price < z30_up:
            z45_lvl = (z30_up + z60_mid) / 2.0
            d_top = (z30_up - price) / pip_size
            d_bot = (price - z60_mid) / pip_size
            d_z45 = abs(price - z45_lvl) / pip_size
            if d_top >= 0.65 and d_bot >= 0.65:
                zone_tag = f"Z45-LATENT@{z45_lvl:.5f} (z30↑{d_top:.1f}p | z60↓{d_bot:.1f}p)"
                latent_bounce_put  = (action == "put"  and price <= z45_lvl and d_z45 <= 0.55 and m_delta <= -0.35 and t_push >= 0.15 and t_rej <= 0.05)
                latent_break_call  = (action == "call" and price >= z45_lvl + 0.20 * pip_size and price >= ema20_val and (t_push >= 0.15 or m_delta >= 0.28) and t_rej <= 0.08)
                if latent_bounce_put:
                    return True, "Z45_BOUNCE", f"{zone_tag}: nến tạo đỉnh xoay mới tại z45 + Delta={m_delta:+.0%} → kích hoạt cản PUT"
                if latent_break_call or (action == "call" and has_break_retest):
                    return True, "Z45_BREAK", f"{zone_tag}: nến vượt bệ phóng z45 + dòng chảy thuận (push={t_push:+.2f}p) → mở khóa CALL"
                if action == "put" and (has_break_retest or (price < ema20_val and t_push >= 0.20 and t_rej <= 0.05)):
                    return True, "Z45_FLOW_PUT", f"{zone_tag}: xuyên thủng z45 thuận sóng giảm (push={t_push:+.2f}p) → mở khóa PUT"
                return False, "BLINDSPOT_1", f"{zone_tag}: cản z45 chưa hình thành (push={t_push:+.2f}p, Delta={m_delta:+.0%}) → chờ xác nhận"

        # ĐIỂM MÙ 2 = CẢN TƯƠNG LAI Z75 (Trung điểm z60 <-> z90)
        if z60_mid is not None and z90_dn is not None and z90_dn < price < z60_mid:
            z75_lvl = (z60_mid + z90_dn) / 2.0
            d_top = (z60_mid - price) / pip_size
            d_bot = (price - z90_dn) / pip_size
            d_z75 = abs(price - z75_lvl) / pip_size
            if d_top >= 0.65 and d_bot >= 0.65:
                zone_tag = f"Z75-LATENT@{z75_lvl:.5f} (z60↑{d_top:.1f}p | z90↓{d_bot:.1f}p)"
                latent_bounce_call = (action == "call" and price >= z75_lvl and d_z75 <= 0.55 and m_delta >= 0.35 and t_push >= 0.15 and t_rej <= 0.05)
                latent_break_put   = (action == "put"  and price <= z75_lvl - 0.20 * pip_size and price <= ema20_val and (t_push >= 0.15 or m_delta <= -0.28) and t_rej <= 0.08)
                if latent_bounce_call:
                    return True, "Z75_BOUNCE", f"{zone_tag}: nến tạo đáy xoay mới tại z75 + Delta={m_delta:+.0%} → kích hoạt cản CALL"
                if latent_break_put or (action == "put" and has_break_retest):
                    return True, "Z75_BREAK", f"{zone_tag}: nến thủng bệ phóng z75 + dòng chảy thuận (push={t_push:+.2f}p) → mở khóa PUT"
                if action == "call" and (has_break_retest or (price > ema20_val and t_push >= 0.20 and t_rej <= 0.05)):
                    return True, "Z75_FLOW_CALL", f"{zone_tag}: vượt lên trên z75 thuận sóng tăng (push={t_push:+.2f}p) → mở khóa CALL"
                return False, "BLINDSPOT_2", f"{zone_tag}: cản z75 chưa hình thành (push={t_push:+.2f}p, Delta={m_delta:+.0%}) → chờ xác nhận"

        return True, "EDGE_OR_AXIS", ""
    except Exception:
        return True, "ERR", ""

def _analyze_microstructure_orderflow(df_m1, tick_tracker_obj, pip_size: float = 0.0001) -> dict:
    """Đo lường dòng chảy vi cấu trúc: Micro-VWAP Z-Score + Tick-Delta Imbalance + Absorption."""
    res = {
        "ready": False,
        "z_score": 0.0,
        "vwap": 0.0,
        "up_ratio": 0.5,
        "delta_imb": 0.0,
        "signal": None,
        "pattern": None,
        "reason": "",
    }
    try:
        if df_m1 is None or len(df_m1) < 16:
            return res

        # 1. Tính Micro-VWAP (trọng số tick volume hoặc range) trên 15 nến M1 gần nhất
        sub = df_m1.iloc[-15:]
        tp = (sub["high"].to_numpy(dtype=float) + sub["low"].to_numpy(dtype=float) + sub["close"].to_numpy(dtype=float)) / 3.0
        if "volume" in sub.columns:
            vol = sub["volume"].to_numpy(dtype=float)
            vol = [v if v > 0 else 1.0 for v in vol]
        else:
            vol = [max(float(h - l), 1e-6) for h, l in zip(sub["high"], sub["low"])]

        v_sum = sum(vol)
        if v_sum <= 0:
            return res
        vwap = sum(p * v for p, v in zip(tp, vol)) / v_sum
        variance = sum(v * ((p - vwap) ** 2) for p, v in zip(tp, vol)) / v_sum
        std = max(math.sqrt(variance), 0.25 * pip_size)

        last_c = df_m1.iloc[-1]
        o, h, l, c = float(last_c["open"]), float(last_c["high"]), float(last_c["low"]), float(last_c["close"])
        z_score = (c - vwap) / std
        res["vwap"] = round(vwap, 6)
        res["z_score"] = round(z_score, 2)

        # 2. Đọc luồng tick trực tiếp 15 giây cuối để tính Tick-Delta & Absorption
        up_ticks, dn_ticks = 0, 0
        first_px, last_px = c, c
        if tick_tracker_obj is not None:
            buf = getattr(tick_tracker_obj, "_ticks", None) or getattr(tick_tracker_obj, "ticks", None)
            if buf and len(buf) >= 6:
                now_ts = time.time()
                recent = []
                for item in list(buf)[-60:]:
                    if isinstance(item, dict):
                        ts_i = float(item.get("ts") or item.get("timestamp") or now_ts)
                        px_i = float(item.get("price") or item.get("close") or item.get("bid") or 0.0)
                    elif isinstance(item, (tuple, list)) and len(item) >= 2:
                        ts_i = float(item[0])
                        px_i = float(item[1])
                    else:
                        continue
                    if px_i > 0 and (now_ts - ts_i) <= 20.0:
                        recent.append(px_i)
                if len(recent) >= 5:
                    first_px, last_px = recent[0], recent[-1]
                    for idx in range(1, len(recent)):
                        if recent[idx] > recent[idx - 1]:
                            up_ticks += 1
                        elif recent[idx] < recent[idx - 1]:
                            dn_ticks += 1

        tot_moves = up_ticks + dn_ticks
        if tot_moves >= 4:
            up_ratio = up_ticks / tot_moves
            delta_imb = (up_ticks - dn_ticks) / tot_moves
        else:
            # Fallback chuẩn từ cấu trúc nội tại nến M1 nếu stream tick ít mẫu
            rng = max(h - l, 1e-9)
            up_ratio = (c - l) / rng
            delta_imb = (c - o) / rng

        net_move_pips = (last_px - first_px) / pip_size if tot_moves >= 4 else (c - o) / pip_size
        res["up_ratio"] = round(up_ratio, 2)
        res["delta_imb"] = round(delta_imb, 2)
        res["ready"] = True

        # 3. Phân loại tín hiệu định lượng vi cấu trúc:
        # (A) Absorption (Hấp thụ lệnh): Nhồi tick 1 chiều >= 70% nhưng giá kẹt cứng (|move| <= 0.06p) tại vùng lệch VWAP
        if abs(delta_imb) >= 0.40 and abs(net_move_pips) <= 0.06 and abs(z_score) >= 0.85:
            sig_dir = "put" if delta_imb > 0 else "call"
            res["signal"] = sig_dir
            res["pattern"] = "Tick_Absorption"
            res["reason"] = f"Hấp thụ lệnh (Delta={delta_imb:+.0%}, move={net_move_pips:+.2f}p, Z={z_score:+.2f}σ) → Đảo chiều {sig_dir.upper()}"
            return res

        # (B) VWAP Mean-Reversion (Hồi quy về đường cân bằng): Giá lệch >= 1.35σ và bắt đầu chững lại
        if z_score <= -1.35 and delta_imb >= -0.25:
            res["signal"] = "call"
            res["pattern"] = "VWAP_MeanRev"
            res["reason"] = f"Lệch đáy Micro-VWAP (Z={z_score:+.2f}σ <= -1.35σ, Delta={delta_imb:+.0%}) → Hồi quy CALL"
            return res
        if z_score >= 1.35 and delta_imb <= 0.25:
            res["signal"] = "put"
            res["pattern"] = "VWAP_MeanRev"
            res["reason"] = f"Lệch đỉnh Micro-VWAP (Z={z_score:+.2f}σ >= +1.35σ, Delta={delta_imb:+.0%}) → Hồi quy PUT"
            return res

        # (C) Micro-Flow Momentum (Thuận dòng chảy tick): Delta áp đảo >= 64% (|imb| >= 0.28) trong vùng cân bằng
        if delta_imb >= 0.28 and c > o and z_score < 1.30:
            res["signal"] = "call"
            res["pattern"] = "Micro_Flow"
            res["reason"] = f"Dòng chảy Tick tăng (UpTick={up_ratio:.0%}, Delta={delta_imb:+.0%}, Z={z_score:+.2f}σ) → CALL"
            return res
        if delta_imb <= -0.28 and c < o and z_score > -1.30:
            res["signal"] = "put"
            res["pattern"] = "Micro_Flow"
            res["reason"] = f"Dòng chảy Tick giảm (UpTick={up_ratio:.0%}, Delta={delta_imb:+.0%}, Z={z_score:+.2f}σ) → PUT"
            return res

        return res
    except Exception:
        return res

def _wait_for_better_entry_price(
    tick_tracker_obj,
    iq_client,
    asset: str,
    action: str,
    ref_price: float,
    pip_size: float = 0.0001,
    min_pullback_pips: float = 0.15,
    max_wait_sec: float = 5.0,
) -> tuple[float, float, str]:
    """Canh nhịp hồi giá 0.15-0.30p trong tối đa 5s đầu của nến mới để tối ưu điểm vào lệnh."""
    start_t = time.monotonic()
    deadline = start_t + max_wait_sec
    best_px = ref_price
    best_gain_pips = 0.0

    def _read_live_tick():
        # Ưu tiên đọc từ stream của tick_tracker (0ms latency)
        if tick_tracker_obj is not None:
            for attr in ("last_price", "latest_price", "_last_price"):
                v = getattr(tick_tracker_obj, attr, None)
                if isinstance(v, (int, float)) and v > 0:
                    return float(v)
            buf = getattr(tick_tracker_obj, "_ticks", None) or getattr(tick_tracker_obj, "ticks", None)
            if buf:
                last_item = buf[-1]
                if isinstance(last_item, dict):
                    v = last_item.get("price") or last_item.get("close") or last_item.get("bid")
                    if v:
                        return float(v)
                elif isinstance(last_item, (tuple, list)) and len(last_item) >= 2:
                    return float(last_item[1])
        return None

    while time.monotonic() < deadline:
        if _stop_event.is_set() or datetime.now().second >= 7:
            break
        cur_px = _read_live_tick()
        if cur_px is not None and cur_px > 0:
            # Lợi thế giá tính bằng pips so với giá đóng nến tham chiếu
            gain_pips = ((ref_price - cur_px) if action == "call" else (cur_px - ref_price)) / pip_size
            if gain_pips > best_gain_pips:
                best_gain_pips = gain_pips
                best_px = cur_px
            # Đạt điểm hồi mục tiêu >= 0.15 pip -> bóp cò ngay!
            if gain_pips >= min_pullback_pips:
                waited = time.monotonic() - start_t
                return cur_px, gain_pips, f"Săn được giá hồi +{gain_pips:.2f}p sau {waited:.1f}s ({ref_price:.5f} → {cur_px:.5f})"
            # Nếu giá chạy thẳng quá +0.35p theo chiều lệnh -> vào ngay kẻo lỡ sóng
            if gain_pips <= -0.35:
                waited = time.monotonic() - start_t
                return cur_px, gain_pips, f"Sóng phi thẳng ({gain_pips:+.2f}p) sau {waited:.1f}s → khớp ngay kẻo lỡ tàu"
        time.sleep(0.10)

    waited = time.monotonic() - start_t
    return best_px, best_gain_pips, f"Hết {waited:.1f}s canh hồi (lợi thế {best_gain_pips:+.2f}p) → khớp lệnh chuẩn"

def main():
    _bootstrap_seed_logs()
    lock_dir = (
        Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData" / "Local"))
        / "EURUSDTradingBot"
        if os.name == "nt"
        else Path(os.environ.get("XDG_RUNTIME_DIR", Path.home() / ".local" / "run"))
        / "eurusd-trading-bot"
    )
    lock_dir.mkdir(parents=True, exist_ok=True)
    instance_lock = open(lock_dir / "single-instance.lock", "a+", encoding="utf-8")
    atexit.register(lambda: instance_lock.close() if not instance_lock.closed else None)
    if os.name == "nt":
        import msvcrt
        try:
            msvcrt.locking(instance_lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            instance_lock.close()
            return 1
    else:
        import fcntl
        try:
            fcntl.flock(instance_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            instance_lock.close()
            return 1
    global _knowledge_brain, _meta_brain, _balance_unavailable, _meta_labeler_gate
    run_started_at = datetime.now().astimezone()
    run_id = f"{run_started_at.strftime('%Y%m%d_%H%M%S_%f')}_{os.getpid()}"
    scan_sequence = 0
    _configure_windowed_logging()
    try:
        _assert_not_otc(TRADING_ASSET, "startup")
    except RuntimeError as error:
        log_msg(f"      ⛔ [OTC-GUARD] {error} → skip", "error")
        return 2
    _load_counter()

    learning_blacklist = {}
    learning_filter_data_status = "disabled"
    if ENABLE_LEARNING_FILTERS:
        learning_report = load_learning_report(_get_learning_report_path())
        if learning_report is None:
            learning_filter_data_status = "unavailable"
            log_msg(
                "      ⚠️ [LEARNING-FILTER] learning_report.json missing or invalid; "
                "blacklist filter inactive",
                "warning",
            )
        else:
            try:
                learning_blacklist = _get_learning_blacklist(
                    learning_report, LEARNING_MIN_PATTERN_SAMPLES
                )
            except (KeyError, ValueError) as exc:
                learning_filter_data_status = "unavailable"
                log_msg(
                    f"      ⚠️ [LEARNING-FILTER] invalid blacklist: {exc}; "
                    "filter inactive",
                    "warning",
                )
            else:
                learning_filter_data_status = "active"
                log_msg(
                    f"      Learning blacklist: {len(learning_blacklist)} patterns "
                    f"with n>={LEARNING_MIN_PATTERN_SAMPLES}",
                    "info",
                )

    cfg369 = Strategy369Config(**STRATEGY_369)
    if isinstance(cfg369.MinVolumeRatio, (tuple, list)):
        cfg369.MinVolumeRatio = float(cfg369.MinVolumeRatio[0])

    zone_mgr = ZoneManager(
        U=cfg369.Unit,
        tolerance_minor=ZONE_TOLERANCE_MINOR,
        tolerance_major=ZONE_TOLERANCE_MAJOR,
        retest_timeout=5,
        grid_profile='small',
    )
    zone_mgr_m5 = ZoneManager(
        U=cfg369.Unit,
        tolerance_minor=ZONE_TOLERANCE_MINOR,
        tolerance_major=ZONE_TOLERANCE_MAJOR,
        retest_timeout=5,
        grid_profile='small',
    )
    zone_mgr_m15 = ZoneManager(
        U=cfg369.Unit,
        tolerance_minor=ZONE_TOLERANCE_MINOR,
        tolerance_major=ZONE_TOLERANCE_MAJOR,
        retest_timeout=5,
        grid_profile='big',
    )

    license_client = LicenseClient(
        server_url=os.environ.get("LICENSE_SERVER_URL", DEFAULT_SERVER_URL),
        license_email=LICENSE_EMAIL,
    )
    dashboard_broker_name = (
        get_broker_name()
        if _HAS_BROKER_FRAMEWORK and USE_BROKER_FRAMEWORK
        else "iq"
    )
    saved_creds = (
        {"api_token": DERIV_API_TOKEN}
        if dashboard_broker_name == "deriv" and DERIV_API_TOKEN
        else (EMAIL, PASSWORD) if dashboard_broker_name == "iq" and EMAIL and PASSWORD
        else None
    )
    dashboard = DashboardState(
        asset=TRADING_ASSET, timeframe=CANDLE_TIME,
        credentials=saved_creds, account_type=ACCOUNT_TYPE,
        option_type=OPTION_TYPE, api_key=TWELVEDATA_API_KEY,
        license_client=license_client,
        broker_name=dashboard_broker_name,
        broker_display_name=get_broker_display_name(dashboard_broker_name),
    )
    _srv, dashboard_url = start_dashboard(dashboard)
    log_msg(f"Dashboard: {dashboard_url}")

    _should_auto_open = (os.name == "nt" or sys.platform == "darwin")
    if _should_auto_open:
        try:
            webbrowser.open(dashboard_url, new=2)
        except Exception as error:
            log_msg(f"→ Open manually: {dashboard_url}")
    else:
        log_msg(f"→ Open manually: {dashboard_url}")

    log_msg(f"========== BOT KHOI DONG - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ==========")
    log_msg(f"Gate audit run_id: {run_id}")
    log_msg("main.py VERSION 9.1.R1 - v8.7 features merged "
            "+ bug A fix + phase lock + TURBO R:R + M1 flip + setup 4 quality")
    log_msg(f"Weekend guard: {'ON' if ENABLE_WEEKEND_GUARD else 'OFF'} | "
            f"Stale guard: {'ON' if ENABLE_STALE_GUARD else 'OFF'}")
    log_msg(f"v8.4 filters: zone_subtype=ON | pa_correlation=ON | "
            f"m15_severity_block={'ON' if ENABLE_M15_SEVERITY_BLOCK else 'OFF'} | "
            f"kb_soft_veto={'ON' if ENABLE_KB_SOFT_VETO else 'OFF'} "
            f"(thr={KB_SOFT_VETO_THRESHOLD:.2f}+{KB_VETO_MARGIN:.2f}) | "
            f"z60_breakout_ext=ON")
    log_msg(
        f"Zone grids: M1/M5 small=ON | "
        f"M15 zbig={'ON' if ENABLE_M15_ZONE_SYSTEM else 'OFF'} | "
        f"MTF entry filter={'ON' if ENABLE_MTF_ZONE_ENTRY_FILTER else 'OFF'}"
    )
    log_msg(
        f"Minor-zone trend soft-pass="
        f"{'ON' if ENABLE_MINOR_ZONE_TREND_OVERRIDE else 'OFF'} | "
        f"min setup={MINOR_ZONE_TREND_OVERRIDE_MIN_STARS}★ | "
        "requires aligned STRONG_TREND + non-sideways M15"
    )
    log_msg(f"v8.4 momentum: {'ON' if (ENABLE_MOMENTUM_FILTER and _HAS_MOMENTUM) else 'OFF'} | "
            f"continuation_downgrade={'ON' if ENABLE_CONTINUATION_DOWNGRADE else 'OFF'}")
    log_msg(
        f"🧪 v8.7.R2 ATR-Norm: "
        f"{'ON' if ENABLE_ATR_NORMALIZED_CONFLUENCE else 'OFF'} | "
        f"Exhaustion: {'ON' if ENABLE_EXHAUSTION_REVERSAL else 'OFF'}"
    )
    log_msg(
        f"Countertrend confirmation: "
        f"{'ON' if ENABLE_COUNTERTREND_CONFIRMATION else 'OFF'} "
        f"(min independent PA={COUNTERTREND_MIN_PA_CONFIRMATIONS})"
    )
    log_msg(
        f"⚡ perf: connect_cache={CONNECT_CHECK_INTERVAL}s | "
        f"balance_adaptive=idle_{BALANCE_IDLE_INTERVAL}s/pending_{BALANCE_PENDING_INTERVAL}s | "
        f"fetch_parallel=ON | m5m15_cache=ON | countdown_poll={COUNTDOWN_POLL_INTERVAL}s"
    )

    # [v20.x] MP-Brain 60D primary (SIM removed)
    global _ai_meta_labeler
    _ai_meta_labeler = AIMetaLabeler()
    meta_labeler = _ai_meta_labeler   # v5: alias
    log_msg(f"🤖 AI-MetaLabeler (GBDT+LogReg): {'ACTIVE' if _ai_meta_labeler.is_ready() else 'WARMUP'} | trained_samples={_ai_meta_labeler.trained_samples}")

    if ENABLE_KNOWLEDGE_BRAIN and _HAS_KNOWLEDGE_BRAIN:
        _knowledge_brain = KnowledgeBrain()

        # v9.x: Meta-Labeler Gate init
        if ENABLE_NEW_META_LABELER:
            try:
                _model_path = Path('models/meta_labeler.pkl')
                if _model_path.exists():
                    _meta_labeler_gate = MetaLabeler(model_path=str(_model_path))
                    log_msg(f'🎯 Meta-Labeler Gate: TRAINED ({_model_path})', 'trade')
                else:
                    _meta_labeler_gate = MetaLabeler()
                    log_msg('🎯 Meta-Labeler Gate: STUB (no model)', 'warning')
            except Exception as _ml_err:
                log_msg(f'⚠️ Meta-Labeler Gate init fail: {_ml_err}', 'warning')
                _meta_labeler_gate = None
        kb_stats = _knowledge_brain.get_stats()
        kb_live = kb_stats['by_source']['live']
        kb_shadow = kb_stats['by_source']['shadow']
        log_msg(
            f"🧠 knowledge_brain v8.2: ACTIVE | "
            f"posterior={kb_stats['n_keys']} keys "
            f"(all L0/L1/L2={kb_stats['by_level']['L0']}/"
            f"{kb_stats['by_level']['L1']}/{kb_stats['by_level']['L2']}) | "
            f"live={kb_live['L0']}/{kb_live['L1']}/{kb_live['L2']} | "
            f"shadow={kb_shadow['L0']}/{kb_shadow['L1']}/{kb_shadow['L2']} | "
            f"legacy mixed={kb_stats['legacy_mixed_keys']} "
            "(preserved; excluded from source-scoped scoring)")
    else:
        reason = "disabled" if not ENABLE_KNOWLEDGE_BRAIN else "module unavailable"
        log_msg(f"🧠 knowledge_brain: OFF ({reason})")

    shadow = None
    shadow_loop = None
    shadow_thread = None
    if ENABLE_SHADOW_MODE and _knowledge_brain is not None:
        async def _fetch_shadow_price():
            iq_client = _iq_holder.get("iq")
            if iq_client is None:
                return None
            candles = await asyncio.to_thread(
                call_with_timeout,
                get_candles_raw,
                iq_client,
                TRADING_ASSET,
                CANDLE_TIME,
                1,
                time.time(),
                timeout=TIMEOUT_GET_CANDLES,
                default=None,
                name="shadow_price",
            )
            if not isinstance(candles, list) or not candles:
                return None
            return _extract_fresh_shadow_price(candles)

        shadow = ShadowMode(
            brain=_knowledge_brain,
            fetch_price=_fetch_shadow_price,
            max_per_pattern_per_day=SHADOW_MAX_PER_PATTERN_PER_DAY,
            enabled_patterns=SHADOW_ENABLED_PATTERNS,
        )
        shadow_loop = asyncio.new_event_loop()

        def _run_shadow_loop():
            asyncio.set_event_loop(shadow_loop)
            shadow_loop.run_forever()

        shadow_thread = threading.Thread(
            target=_run_shadow_loop,
            daemon=True,
            name="ShadowModeLoop",
        )
        shadow_thread.start()
        try:
            asyncio.run_coroutine_threadsafe(
                shadow.start(), shadow_loop
            ).result(timeout=5)
        except (RuntimeError, TimeoutError) as error:
            log_msg(f"[SHADOW] Unable to start worker: {error}", "warning")
            shadow_loop.call_soon_threadsafe(shadow_loop.stop)
            shadow_thread.join(timeout=5)
            shadow = None
            shadow_loop = None
            shadow_thread = None
        else:
            log_msg(
                f"[SHADOW] ACTIVE | patterns={len(SHADOW_ENABLED_PATTERNS)} | "
                f"max={SHADOW_MAX_PER_PATTERN_PER_DAY}/pattern/day",
                "info",
            )
    def _stop_shadow_mode():
        if shadow is None or shadow_loop is None:
            return
        if shadow_loop.is_running():
            try:
                asyncio.run_coroutine_threadsafe(
                    shadow.stop(), shadow_loop
                ).result(timeout=10)
            except TimeoutError as error:
                log_msg(f"[SHADOW] Worker shutdown timed out: {error}", "warning")
            shadow_loop.call_soon_threadsafe(shadow_loop.stop)
        if shadow_thread is not None:
            shadow_thread.join(timeout=5)

    if shadow is not None:
        atexit.register(_stop_shadow_mode)
    elif ENABLE_SHADOW_MODE:
        log_msg(
            "[SHADOW] Disabled because KnowledgeBrain is unavailable or disabled",
            "warning",
        )

    if _HAS_META_BRAIN:
        _meta_brain = AdaptiveMetaBrain(
            max_daily_loss=DAILY_LOSS_LIMIT,
            max_consec_loss=MAX_CONSECUTIVE_LOSSES,
            pause_sec=CONSECUTIVE_LOSS_PAUSE_SECONDS,
            new_regime_penalty=NEW_REGIME_PENALTY,
            new_pullback_regime_penalty=NEW_PULLBACK_REGIME_PENALTY,
        )
        _vn_today_reset = (datetime.now(timezone.utc) + timedelta(hours=7)).date().isoformat()
        if getattr(_meta_brain, "_last_vn_date", None) != _vn_today_reset:
            _meta_brain._last_vn_date = _vn_today_reset
            if hasattr(_meta_brain, "daily_pnl"):
                _meta_brain.daily_pnl = 0.0
            if hasattr(_meta_brain, "_daily_pnl"):
                _meta_brain._daily_pnl = 0.0
            if hasattr(_meta_brain, "consec_losses"):
                _meta_brain.consec_losses = 0
        sa_rep = _meta_brain.get_self_awareness_report()

        # v8.9 Tier 1: auto-reset WR20 nếu data cũ lỗi thời
        if (
            ENABLE_METABRAIN_WR20_RESET
            and sa_rep['wr_20'] is not None
            and sa_rep['samples'] >= METABRAIN_WR20_RESET_MIN_SAMPLES
            and sa_rep['wr_20'] < METABRAIN_WR20_RESET_THRESHOLD
        ):
            log_msg(
                f"[MetaBrain] WR20={sa_rep['wr_20']}% < "
                f"{METABRAIN_WR20_RESET_THRESHOLD}% — attempting WR20 reset",
                "warning",
            )
            reset_ok = False
            try:
                reset_report = _meta_brain.reset_wr20()
                if (
                    reset_report.get('wr_20') is None
                    and reset_report.get('samples') == 0
                ):
                    reset_ok = True
                    log_msg(
                        f"[MetaBrain] WR20 reset verified "
                        f"({sa_rep['wr_20']}% → no rolling samples)"
                    )
                else:
                    log_msg(
                        "[MetaBrain] reset_wr20() returned unexpected state: "
                        f"{reset_report}",
                        "warning",
                    )
            except Exception as exc:
                log_msg(f"[MetaBrain] reset_wr20() failed: {exc}", "warning")
            if not reset_ok:
                log_msg(
                    "[MetaBrain] WR20 reset could not be verified; "
                    "retaining existing state",
                    "warning",
                )
            sa_rep = _meta_brain.get_self_awareness_report()

        log_msg(
            f"🧬 AdaptiveMetaBrain v9.0: ACTIVE | strictness={sa_rep['global_strictness']}x | "
            f"WR20={sa_rep['wr_20']}% | daily_pnl=${sa_rep['daily_pnl']:+.2f} | "
            f"CB={MAX_CONSECUTIVE_LOSSES} losses/{CONSECUTIVE_LOSS_PAUSE_SECONDS // 60}m | "
            f"daily_loss_limit=${DAILY_LOSS_LIMIT:.2f}"
        )

    if ENABLE_MOMENTUM_FILTER and _HAS_MOMENTUM:
        log_msg(f"📊 momentum_analyzer v8.3: ACTIVE (RSI, position, stoch, consec, maD, breakout)")
    elif ENABLE_MOMENTUM_FILTER and not _HAS_MOMENTUM:
        log_msg("📊 momentum_analyzer: MISSING — momentum filter disabled", "warning")

    def update_conn(status):
        labels = {"connecting": "Connecting", "connected": "Connected",
                  "failed": "Login failed", "error": "Connection error"}
        _heartbeat()
        dashboard.update(connection_status=status, bot_status=labels.get(status, status))

    _license_attempt = {'n': 0}
    _license_retry_delay = 60
    while True:
        _license_attempt['n'] += 1
        log_msg(f"      [license] check attempt {_license_attempt['n']}...")
        try:
            _lic_ok = call_with_timeout(license_client.check, timeout=15,
                                         default=False, name="license_check")
        except Exception as e:
            log_msg(f"      [license] EXCEPTION: {e}", "warning")
            _lic_ok = False

        if _lic_ok:
            log_msg(f"      [license] OK")
            break

        license_state = license_client.snapshot()
        dashboard.update(license=license_state, bot_running=False,
                          bot_status="License required")
        log_msg(f"      [license] failed - retry in {_license_retry_delay}s", "warning")
        if _license_attempt['n'] >= 30:
            log_msg(f"      [license] All attempts failed. Check internet/LICENSE_EMAIL.", "error")
        time.sleep(_license_retry_delay)
        _license_retry_delay = min(_license_retry_delay * 2, 900)

    dashboard.update(license=license_client.snapshot())
    dashboard.authorize_license_startup()

    credentials = dashboard.get_credentials() or dashboard.wait_for_credentials()
    initial_settings = dashboard.get_runtime_settings()
    while True:
        try:
            _ui_broker = getattr(dashboard, "_broker_name", None)
            initial_broker = None
            if _ui_broker and _HAS_BROKER_FRAMEWORK and USE_BROKER_FRAMEWORK:
                initial_broker = create_broker(_ui_broker)
            iq = connect_iq_with_heartbeat(
                broker=initial_broker,
                on_status=update_conn,
                credentials=credentials,
                credentials_provider=dashboard.get_credentials,
                account_type=ACCOUNT_TYPE,
                account_type_provider=dashboard.get_account_type,
            )
            break
        except Exception as _conn_err:
            print(f'⏳ Chờ nhập thông tin kết nối mới trên Dashboard ({_conn_err})...')
            _rev = getattr(dashboard, 'connection_revision', 0)
            while getattr(dashboard, 'connection_revision', 0) == _rev:
                time.sleep(0.5)
    applied_conn_rev = initial_settings["connection_revision"]
    api_key = initial_settings["api_key"]
    pv = PriceValidator(api_key) if (VALIDATE_CANDLE and _HAS_PV and api_key) else None

    _iq_holder['iq'] = iq
    tick_tracker = TickMomentumTracker(asset=TRADING_ASSET)
    tick_tracker.start(iq)
    threading.Thread(
        target=_chart_live_updater_thread,
        args=(dashboard,),
        daemon=True,
        name="ChartLiveUpdater",
    ).start()
    threading.Thread(target=_watchdog_thread, args=(dashboard,), daemon=True,
                     name="Watchdog").start()
    _heartbeat()

    risk_mgr = RiskManager()
    stats = StatsManager(account_type=initial_settings["account_type"])
    _stats_holder['stats'] = stats
    _risk_mgr_holder['manager'] = risk_mgr
    tracker = TradeTracker(
        broker=iq,
        balance_provider=lambda: _get_balance(
            _iq_holder.get('iq'), default=None, name="tracker_balance"
        ),
        journal_path='trades.jsonl',
        logger=lambda message: log_msg(message, "trade"),
        on_resolved=_handle_tracker_resolution,
        result_provider=get_trade_result,
        candles_provider=_get_trade_expiry_candles,
        call_timeout=TIMEOUT_GET_BALANCE,
        resolution_lock=_pending_results_lock,
    )
    _tracker_holder['tracker'] = tracker
    tracker.start()
    log_msg("🧾 trade_tracker: ACTIVE (executor + balance + candle fallback)", "info")

    threading.Thread(target=_balance_updater_thread, args=(dashboard,), daemon=True,
                     name="BalanceUpdater").start()

    def _bot_status_snapshot():
        return stats.status_snapshot(current_balance=_get_last_balance())

    license_client.set_bot_status_stats_provider(_bot_status_snapshot)

    def _poll_results_during_countdown():
        now = time.time()
        if now - _countdown_poll['last'] < COUNTDOWN_POLL_INTERVAL:
            return
        _countdown_poll['last'] = now
        iq_client = _iq_holder.get("iq")
        if iq_client is not None:
            check_pending_results(iq_client, stats, risk_mgr)

    global _countdown_result_callback
    _countdown_result_callback = _poll_results_during_countdown

    log_msg("🔍 [STARTUP] Reading balance (retrying until a positive balance is available)...")
    startup_bal = None
    startup_attempt = 0
    while startup_bal is None or startup_bal <= 0:
        if _stop_event.is_set():
            break
        startup_attempt += 1
        startup_bal = _get_balance(iq, default=None, name="startup_balance",
                                    retries=2, retry_delay=2.0)
        if startup_bal is not None and startup_bal > 0:
            log_msg(f"   ✓ attempt {startup_attempt}: ${startup_bal:.2f}")
            break
        if startup_attempt == 1 or startup_attempt % 5 == 0:
            log_msg(
                f"   ✗ attempt {startup_attempt} failed; will keep retrying",
                "warning"
            )
        _stop_event.wait(3)

    log_msg(f"   Config account_type: {ACCOUNT_TYPE}")
    log_msg(f"   Runtime account_type: {initial_settings['account_type']}")

    if startup_bal is None or startup_bal <= 0:
        log_msg(
            "❌ [CRITICAL] Startup stopped before a positive balance was available — "
            "ALL TRADES BLOCKED until balance available",
            "error"
        )
        _balance_unavailable = True
        dashboard.update(current_balance=0.0,
                          bot_status="⚠️ Balance unavailable — NO TRADING")
    else:
        log_msg(f"✅ [STARTUP] Balance: ${startup_bal:.2f}")
        _balance_unavailable = False
        stats.set_start_balance(startup_bal)
        dashboard.update(current_balance=startup_bal, connection_status="connected")
        _set_last_balance(startup_bal)

        try:
            stake_check = dashboard.get_invest_amount()
            if stake_check is not None:
                if startup_bal < float(stake_check):
                    log_msg(
                        f"⚠️ [CRITICAL] Balance ${startup_bal:.2f} < Stake ${float(stake_check):.2f} "
                        f"— trades will FAIL.",
                        "error"
                    )
                else:
                    log_msg(f"✅ Balance ${startup_bal:.2f} >= Stake ${float(stake_check):.2f}")
        except Exception:
            pass

    log_msg(f"Trading asset: {TRADING_ASSET}")
    log_msg(f"Option type: {OPTION_TYPE} | Expiry: {TRADE_EXPIRY_MINUTES}m")
    log_msg(
        f"Regime range sanity: "
        f"{'ON' if ENABLE_REGIME_RANGE_SANITY else 'OFF'} | "
        f"lookback={REGIME_RANGE_LOOKBACK} candles | "
        f"ATR scale={REGIME_RANGE_ATR_SCALE:.2f}"
    )
    log_msg(
        f"Market structure: {'ON' if ENABLE_MARKET_STRUCTURE else 'OFF'} "
        f"swing L/R={STRUCTURE_SWING_LEFT}/{STRUCTURE_SWING_RIGHT} | "
        f"prominence={STRUCTURE_MIN_PROMINENCE / PIP_SIZE:.1f}p | "
        f"equal={STRUCTURE_EQUAL_TOLERANCE / PIP_SIZE:.1f}p | "
        f"BOS buffer={STRUCTURE_BOS_BUFFER / PIP_SIZE:.1f}p | "
        f"swing retest={'ON' if ENABLE_SWING_RETEST_CONFIRMATION else 'OFF'} "
        f"tol={STRUCTURE_RETEST_TOLERANCE / PIP_SIZE:.1f}p/"
        f"{STRUCTURE_RETEST_MAX_BARS} bars | bonus={SWING_RETEST_STAR_BONUS}*"
    )
    log_msg(f"5-FILTER: F1>={MIN_STARS_FOR_OPPOSITE_M5}* | "
            f"F2>={MIN_STARS_FOR_VOLUME_BYPASS}* "
            f"(strict bypass>={F2_STRICT_MIN_SETUP_STARS}* + zone + strong/B&R) | "
            f"F3>={MIN_STARS_FOR_WEAK_PA}* | F4>={MIN_STARS_FOR_M5_M15_CONFLICT}* | "
            f"F5>={MIN_STARS_FOR_NO_ZONE_CONFLUENCE}* | F6>={MIN_STARS_FOR_SIDEWAYS}*")
    log_msg(
        f"PA Momentum pattern: "
        f"{'ON' if ENABLE_MOMENTUM_PA_PATTERN else 'OFF'} | "
        f"body>={MOMENTUM_PA_MIN_BODY_PIPS:.1f}p | "
        f"body/range>={MOMENTUM_PA_MIN_BODY_RATIO:.2f}"
    )
    log_msg(f"v8.2: M15 high severity requires {M15_HIGH_SEVERITY_STARS_REQUIRED}★")
    log_msg(f"Trade counter: {_trades_today['date']} count={_trades_today['count']}")
    log_msg("Press Ctrl+C to stop.\n")

    try:
        cur_bal = _get_balance(iq, default=0.0, name="initial_dashboard_balance")
        stats.display_dashboard(cur_bal)
    except Exception:
        pass


    # ============ 14. MAIN TRADING LOOP & ORDER EXECUTION ============
    consecutive_failures = 0
    last_cleanup = time.time()
    _new_broker = None

    while True:
        try:
            dashboard.update(
                current_signal="SKIP",
                current_signal_reason="Preparing the next scan.",
            )
            if not license_client.check():
                dashboard.update(
                    current_signal_reason="License check failed; scanning is paused.",
                )
                license_state = license_client.snapshot()
                if dashboard.is_running():
                    dashboard.pause_for_license(license_state)
                else:
                    dashboard.update(license=license_state)
                _poll_results_during_countdown()
                _stop_event.wait(2)
                continue
            dashboard.update(license=license_client.snapshot())
            _heartbeat()

            if time.time() - last_cleanup > 600:
                cleanup_old_results(max_age_seconds=3600)
                last_cleanup = time.time()

            runtime_settings = dashboard.get_runtime_settings()
            if runtime_settings["connection_revision"] != applied_conn_rev:
                dashboard.update(
                    current_balance=None,
                    connection_status="connecting",
                    login_message="",
                )
                _new_broker = runtime_settings.get("broker_name") or getattr(dashboard, "_broker_name", None)
                if _new_broker:
                    import config as _cfg_live
                    _cfg_live.BROKER_NAME = _new_broker
                    globals()["BROKER_NAME"] = _new_broker
                if getattr(iq, "name", None) and _new_broker and getattr(iq, "name", None) != _new_broker:
                    print(f"🔄 Switching active broker: {getattr(iq, 'name', '').upper()} -> {_new_broker.upper()}")
                    try:
                        iq.disconnect()
                    except Exception:
                        pass
                try:
                    from brokers.factory import create_broker as _cb_swap
                    iq = connect_iq_with_heartbeat(
                        broker=_cb_swap(_new_broker or getattr(iq, "name", None) or get_broker_name() or "iq"),
                        on_status=update_conn, credentials=runtime_settings["credentials"],
                        credentials_provider=dashboard.get_credentials,
                        account_type=runtime_settings["account_type"],
                        account_type_provider=dashboard.get_account_type,
                    )
                    _iq_holder["iq"] = iq
                    tracker.broker = iq
                    tick_tracker.update_client(iq)
                    stats = StatsManager(account_type=runtime_settings["account_type"])
                    _stats_holder["stats"] = stats
                    _set_last_balance(None)
                    _invalidate_candle_cache()
                    _invalidate_connection_cache()
                    license_client.set_bot_status_stats_provider(_bot_status_snapshot)
                    _last_processed_candle_from["ts"] = None
                    try:
                        balance = _get_balance(iq, default=None, name="account_switch_balance")
                        if balance is not None:
                            stats.set_start_balance(balance)
                            dashboard.update(current_balance=balance, connection_status="connected")
                            _set_last_balance(float(balance))
                            _balance_unavailable = False
                    except Exception:
                        logging.exception("balance update error")
                except Exception as _reconn_err:
                    print(f"⚠️ Broker switch failed: {_reconn_err}")
                    dashboard.set_running(False)
                    dashboard.update(
                        connection_status="failed",
                        bot_status="Broker connection failed; update credentials to retry",
                        login_message=str(_reconn_err),
                    )
                applied_conn_rev = runtime_settings["connection_revision"]
                continue

            if runtime_settings["api_key"] != api_key:
                api_key = runtime_settings["api_key"]
                pv = PriceValidator(api_key) if (VALIDATE_CANDLE and _HAS_PV and str(api_key or '').strip()) else None

            if not dashboard.is_running():
                dashboard.update(bot_status="Paused")
                dashboard.update(
                    current_signal_reason="Bot is paused; no signal scan is running.",
                )
                _poll_results_during_countdown()
                dashboard.wait_for_resume(timeout=2)
                continue

            if _meta_brain is not None:
                cb_ok, cb_reason = _meta_brain.can_trade_now()
                if not cb_ok:
                    log_msg(f"⏸️ [CIRCUIT-BREAKER] Tạm dừng đặt lệnh: {cb_reason} (đang quan sát nền...)", "warning")
                    dashboard.update(bot_status=f"Circuit Breaker: {cb_reason}")
                    dashboard.update(
                        current_signal_reason=(
                            f"Circuit breaker active: {cb_reason}"
                        ),
                    )
                    _poll_results_during_countdown()
                    _heartbeat()
                    _stop_event.wait(5)
                    continue

            now = datetime.now()
            scan_sequence += 1
            scan_context = {
                "run_id": run_id,
                "scan_id": f"{run_id}_{scan_sequence:06d}_{TRADING_ASSET}",
                "asset": TRADING_ASSET,
                "candle_ts": None,
                "m5_pos": None,
                "direction": None,
                "pattern": None,
                "patterns": [],
                "stars": None,
            }
            setup_stars = 0
            tick_info = None
            _bypass_f2_volume_by_tick_surge = False   # v8.13: reset mỗi scan
            _ai_win_prob = None
            _mp_res = {}
            _unified_brain_score = 0.0
            calendar_weekend = ENABLE_WEEKEND_GUARD and now.weekday() >= 5
            scan_started_late = not _is_live_entry_window_open(now, now)
            _emit_trade_debug_event(
                "scan_started",
                scan_context,
                started_at=now.astimezone().isoformat(timespec="seconds"),
                scan_started_late=scan_started_late,
            )
            _emit_gate_event(
                scan_context,
                "SCAN_LATE",
                "skip" if scan_started_late else "pass",
                (
                    f"scan started at second {now.second}; live order disabled"
                    if scan_started_late
                    else "scan started within the live-entry window"
                ),
            )
            dashboard.update(bot_status="Waiting for next candle")
            dashboard.update(
                current_signal="SKIP",
                current_signal_reason="Waiting for the next scan.",
            )

            if scan_started_late:
                log_msg(
                    f"      ⚠️ [SCAN-LATE] started at second {now.second}; "
                    "analyze latest closed candle, live order disabled",
                    "warning",
                )

            now_str = now.strftime('%H:%M:%S')
            session = detect_session(now)
            dashboard.update(
                bot_status="Scanning",
                last_scan=now_str,
                session=session,
                current_signal="SKIP",
                current_signal_reason="Analyzing the current candle.",
            )
            log_msg(f"\n[{now_str}] --- SCANNING (Session: {session}) ---")
            _flush_phase_times()

            with _phase("check_connect"):
                connected = _is_connected_cached(iq)
            if not connected:
                _emit_gate_event(
                    scan_context,
                    "CONNECTION",
                    "block",
                    "IQ Option connection is unavailable; reconnecting",
                )
                log_msg("Connection lost; reconnecting...", "warning")
                dashboard.update(connection_status="disconnected")
                iq = connect_iq_with_heartbeat(
                    on_status=update_conn, credentials=dashboard.get_credentials(),
                    credentials_provider=dashboard.get_credentials,
                    account_type=dashboard.get_account_type(),
                    account_type_provider=dashboard.get_account_type,
                )
                _iq_holder['iq'] = iq
                tracker.broker = iq
                tick_tracker.update_client(iq)
                _invalidate_candle_cache()
                _invalidate_connection_cache()
                _last_processed_candle_from['ts'] = None
                continue
            _emit_gate_event(
                scan_context,
                "CONNECTION",
                "pass",
                "IQ Option connection is available",
            )
            dashboard.update(connection_status="connected")

            if check_pending_results(iq, stats, risk_mgr):
                try:
                    with _phase("result_balance"):
                        bal_now = _get_balance(iq, default=0.0, name="result_balance")
                    stats.display_dashboard(bal_now)
                except Exception:
                    pass

            asset_status = "UNKNOWN"
            if ENABLE_ASSET_CHECK:
                asset_status, from_cache = check_asset_status(
                    iq, force_refresh=calendar_weekend
                )
                tag = "[cache]" if from_cache else "[fresh]"
                dashboard.update(asset=TRADING_ASSET, asset_status=asset_status,
                                  trade_availability=asset_status)
                if asset_status == "OPEN":
                    log_msg(f"      Asset: {TRADING_ASSET} OPEN {tag}")
                elif asset_status == "CLOSED":
                    log_msg(f"      Asset: {TRADING_ASSET} CLOSED {tag}", "warning")
                else:
                    log_msg(f"      Asset: {TRADING_ASSET} UNKNOWN {tag}")

            _emit_gate_event(
                scan_context,
                "ASSET_AVAILABILITY",
                "block" if ENABLE_ASSET_CHECK and asset_status != "OPEN" else "pass",
                (
                    f"{TRADING_ASSET} status is {asset_status}"
                    if ENABLE_ASSET_CHECK
                    else "asset availability check disabled"
                ),
                evaluated=ENABLE_ASSET_CHECK,
            )
            if asset_status == "CLOSED" and not calendar_weekend:
                log_msg(
                    f"      ⛔ [ASSET-CLOSED] {TRADING_ASSET} is closed outside "
                    "calendar weekend → skip",
                    "warning",
                )
                dashboard.update(bot_status="Asset closed")
                wait_until_next_minute(dashboard)
                continue

            weekend_observation = _is_weekend_observation(
                now, asset_status, asset_check_enabled=ENABLE_ASSET_CHECK
            )
            if weekend_observation:
                weekday_name = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][now.weekday()]
                log_msg(
                    f"      Weekend ({weekday_name}) - observation only "
                    f"(broker availability: {asset_status})",
                    "warning",
                )
                dashboard.update(bot_status=f"Weekend observation ({weekday_name})")
            elif calendar_weekend:
                log_msg(
                    f"      ✅ [WEEKEND-GUARD] broker reports {TRADING_ASSET} OPEN "
                    "on fresh check; trading allowed",
                    "trade",
                )
            _emit_gate_event(
                scan_context,
                "WEEKEND_GUARD",
                "skip" if weekend_observation else "pass",
                (
                    f"weekend observation only; broker status={asset_status}"
                    if weekend_observation
                    else "weekend trade guard permits this scan"
                    if calendar_weekend
                    else "not a weekend observation"
                ),
                evaluated=ENABLE_WEEKEND_GUARD,
            )

            will_trade = not weekend_observation and not scan_started_late
            if ENABLE_ASSET_CHECK and asset_status != "OPEN":
                will_trade = False

            risk_allows_trade = risk_mgr.can_trade()
            _emit_gate_event(
                scan_context,
                "RISK_MANAGER",
                "pass" if risk_allows_trade else "block",
                "risk manager permits order placement"
                if risk_allows_trade
                else "risk manager paused order placement",
            )
            if not risk_allows_trade:
                if will_trade:
                    log_msg("Risk manager paused order placement", "warning")
                will_trade = False

            cur_balance, (df, df_m5, df_m15) = _fetch_scan_inputs(iq)
            if cur_balance is not None and cur_balance > 0:
                dashboard.update(current_balance=cur_balance)

            if df is None or len(df) < 50:
                _emit_gate_event(
                    scan_context,
                    "CANDLE_DATA",
                    "block",
                    "M1 candle data missing or fewer than 50 candles",
                )
                consecutive_failures += 1
                log_msg(f"Unable to retrieve M1 data (attempt {consecutive_failures})", "error")
                if consecutive_failures >= 3:
                    countdown(60, "No M1 data", dashboard)
                else:
                    countdown(10, "Retrying", dashboard)
                continue
            _emit_gate_event(
                scan_context,
                "CANDLE_DATA",
                "pass",
                f"received {len(df)} M1 candles",
            )
            consecutive_failures = 0

            if 'from' in df.columns:
                if df.iloc[-1]['from'] + CANDLE_TIME > time.time():
                    df = df.iloc[:-1].reset_index(drop=True)

            if len(df) < 50:
                _emit_gate_event(
                    scan_context,
                    "CANDLE_DATA",
                    "block",
                    "fewer than 50 closed M1 candles",
                )
                log_msg("      Not enough closed candles")
                wait_until_next_minute(dashboard)
                continue

            last = df.iloc[-1]
            prev = df.iloc[-2]
            atr_params = get_atr_scaled_params(df)

            log_msg(
                f"      📏 [ATR14={atr_params['atr_pips']}p] "
                f"ZoneTol={atr_params['zone_tol_minor'] / PIP_SIZE:.1f}p | "
                f"RR_min={atr_params['min_rr_edge_pips']}p | "
                f"NewsThr={atr_params['news_range_threshold'] / PIP_SIZE:.0f}p",
                "trade"
            )
            _atr_val_now = float(atr_params.get("atr_pips", 1.0) or 1.0)
            _min_atr_floor = 0.38 if session == "ASIA" else 0.60
            if _atr_val_now < _min_atr_floor:
                _dead_atr_msg = f"Thị trường đóng băng (ATR14={_atr_val_now:.2f}p < {_min_atr_floor:.2f}p) → tạm nghỉ"
                _emit_gate_event(scan_context, "LOW_ATR_GUARD", "block", _dead_atr_msg)
                log_msg(f"      ⛔ [LOW-ATR-GUARD] {_dead_atr_msg} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=_dead_atr_msg)
                continue
            elif _atr_val_now < 0.95:
                scan_context["_low_atr_sniper_mode"] = True
                log_msg(f"      🎯 [MODE: LOW-ATR-SNIPER] Biên hẹp ({_atr_val_now:.2f}p < 0.95p) → chỉ bắn bật mép BB(20,2)+Cản hoặc Tick Surge >= 1.30x (2m)", "trade")
            else:
                log_msg(f"      ⚡ [MODE: NORMAL-ATR] Biên độ chuẩn ({_atr_val_now:.2f}p >= 0.95p) → kích hoạt đầy đủ chiến thuật", "trade")
            current_from = float(last['from']) if 'from' in df.columns else None
            m5_position = _m5_position_for_scan_time(now)
            skip_live_trade_m5_slot = _should_skip_live_trade_for_m5_position(
                m5_position
            )
            try:
                candle_ts = (
                    datetime.fromtimestamp(current_from)
                    .astimezone()
                    .isoformat(timespec="seconds")
                    if current_from is not None
                    else None
                )
            except (OSError, OverflowError, ValueError) as error:
                candle_ts = str(current_from)
                logging.warning(
                    "Unable to format candle timestamp for run_id=%s scan_id=%s: %s",
                    run_id,
                    scan_context["scan_id"],
                    error,
                )
            scan_context["candle_ts"] = candle_ts
            scan_context["m5_pos"] = m5_position
            _emit_gate_event(
                scan_context,
                "M5_TIMING",
                "skip" if skip_live_trade_m5_slot else "pass",
                (
                    f"M{m5_position} candle is analysis-only"
                    if skip_live_trade_m5_slot
                    else f"M{m5_position} candle permits live timing"
                ),
            )
            if skip_live_trade_m5_slot:
                will_trade = False
                dashboard.update(
                    current_signal="SKIP",
                    current_signal_reason=(
                        f"M{m5_position} candle: analyze patterns; live trade disabled."
                    ),
                )

            if ENABLE_STALE_GUARD:
                try:
                    current_ohlc = (float(last['open']), float(last['high']),
                                    float(last['low']), float(last['close']))
                    if _stale_tracker['ohlc'] == current_ohlc:
                        _stale_tracker['count'] += 1
                        if _stale_tracker['count'] >= STALE_THRESHOLD:
                            _emit_gate_event(
                                scan_context,
                                "STALE_DATA",
                                "block",
                                f"unchanged OHLC for {_stale_tracker['count']} candles",
                            )
                            log_msg(f"      🛑 Frozen data for {_stale_tracker['count']} candles",
                                    "warning")
                            dashboard.update(bot_status="Frozen data")
                            countdown(STALE_SLEEP_SECONDS, "Stale data", dashboard)
                            _stale_tracker['count'] = 0
                            continue
                    else:
                        _stale_tracker['ohlc'] = current_ohlc
                        _stale_tracker['count'] = 0
                    _emit_gate_event(
                        scan_context,
                        "STALE_DATA",
                        "pass",
                        "candle OHLC changed or stale threshold not reached",
                    )
                except (KeyError, TypeError, ValueError) as error:
                    logging.warning("Stale-data check failed: %s", error)
                    _emit_gate_event(
                        scan_context,
                        "STALE_DATA",
                        "fallback_bypass",
                        f"{type(error).__name__}: {error}",
                        fallback=True,
                        evaluated=False,
                    )
            else:
                _emit_gate_event(
                    scan_context,
                    "STALE_DATA",
                    "pass",
                    "stale-data guard disabled",
                    evaluated=False,
                )

            chart_candles = prepare_chart_candles(df)
            if chart_candles:
                dashboard.update(chart_candles=chart_candles, last_candle=chart_candles[-1],
                                  last_price=chart_candles[-1]["close"])

            log_msg(f"      M1: O={last['open']:.5f} H={last['high']:.5f} "
                    f"L={last['low']:.5f} C={last['close']:.5f}")

            df_m5_closed = _closed_candles(df_m5, 300)
            if df_m5_closed is None or len(df_m5_closed) < 20:
                _emit_gate_event(
                    scan_context,
                    "M5_DATA",
                    "block",
                    "M5 data missing or fewer than 20 closed candles",
                )
                log_msg("      Not enough M5 data")
                wait_until_next_minute(dashboard)
                continue
            _emit_gate_event(
                scan_context,
                "M5_DATA",
                "pass",
                f"received {len(df_m5_closed)} closed M5 candles",
            )

            trend, sideways = trend_369(df_m5_closed, adx_threshold=ADX_THRESHOLD)
            log_msg(f"      M5: {_trend_str(trend, sideways)}")

            t15, s15 = 0, True
            df_m15_closed = None
            if (
                ENABLE_M15_TREND
                or ENABLE_M15_ZONE_SYSTEM
                or ENABLE_MARKET_STRUCTURE
            ):
                if df_m15 is not None:
                    df_m15_closed = _closed_candles(df_m15, 900)
                if (
                    ENABLE_M15_TREND
                    and df_m15_closed is not None
                    and len(df_m15_closed) >= 50
                ):
                    t15, s15 = trend_369(df_m15_closed)
                    log_msg(f"      M15: {_trend_str(t15, s15)}")
                elif ENABLE_M15_TREND:
                    log_msg("      M15: insufficient closed data for trend")

            market_structure = {}
            structure_m5_trend = None
            if df_m5_closed is not None and len(df_m5_closed) >= 20:
                structure_m5_trend, _ = trend_369(df_m5_closed)
            if ENABLE_MARKET_STRUCTURE:
                structure_frames = (
                    ("M1", df),
                    ("M5", df_m5_closed),
                    ("M15", df_m15_closed),
                )
                structure_log_parts = []
                for timeframe, structure_df in structure_frames:
                    if structure_df is None or structure_df.empty:
                        market_structure[timeframe] = {
                            "ready": False,
                            "structure": "UNAVAILABLE",
                            "swing_high": None,
                            "swing_high_label": None,
                            "swing_low": None,
                            "swing_low_label": None,
                            "bos": "NONE",
                            "bos_level": None,
                            "bos_kind": "NONE",
                            "structure_retest": "NONE",
                            "structure_retest_level": None,
                            "structure_retest_kind": "NONE",
                            "structure_event": "NONE",
                        }
                        continue

                    try:
                        structure_df = analyze_market_structure(
                            structure_df,
                            left=STRUCTURE_SWING_LEFT,
                            right=STRUCTURE_SWING_RIGHT,
                            min_prominence=STRUCTURE_MIN_PROMINENCE,
                            equal_tolerance=STRUCTURE_EQUAL_TOLERANCE,
                            min_break_buffer=STRUCTURE_BOS_BUFFER,
                            retest_tolerance=STRUCTURE_RETEST_TOLERANCE,
                            retest_max_bars=STRUCTURE_RETEST_MAX_BARS,
                        )
                        snapshot = market_structure_snapshot(structure_df)
                    except (KeyError, TypeError, ValueError, OverflowError) as exc:
                        log_msg(
                            f"      ⚠️ [STRUCTURE] {timeframe} analysis failed: {exc}",
                            "warning",
                        )
                        market_structure[timeframe] = {
                            "ready": False,
                            "structure": "ERROR",
                            "swing_high": None,
                            "swing_high_label": None,
                            "swing_low": None,
                            "swing_low_label": None,
                            "bos": "NONE",
                            "bos_level": None,
                            "bos_kind": "NONE",
                            "structure_retest": "NONE",
                            "structure_retest_level": None,
                            "structure_retest_kind": "NONE",
                            "structure_event": "NONE",
                        }
                        continue

                    market_structure[timeframe] = snapshot
                    last_structure_candle = structure_df.iloc[-1]
                    candle_key = (
                        last_structure_candle["from"]
                        if "from" in structure_df.columns
                        else tuple(
                            float(last_structure_candle[column])
                            for column in ("high", "low", "close")
                        )
                    )
                    if _market_structure_last_logged.get(timeframe) != candle_key:
                        high_label = snapshot["swing_high_label"] or "--"
                        low_label = snapshot["swing_low_label"] or "--"
                        high_value = snapshot["swing_high"]
                        low_value = snapshot["swing_low"]
                        high_text = (
                            f"{high_label}@{high_value:.5f}"
                            if high_value is not None else "--"
                        )
                        low_text = (
                            f"{low_label}@{low_value:.5f}"
                            if low_value is not None else "--"
                        )
                        bos_text = snapshot["bos"]
                        if snapshot["bos_level"] is not None:
                            bos_text += f"@{snapshot['bos_level']:.5f}"
                        retest_text = snapshot["structure_retest"]
                        if snapshot["structure_retest_level"] is not None:
                            retest_text += (
                                f"@{snapshot['structure_retest_level']:.5f}"
                            )
                        structure_log_parts.append(
                            f"{timeframe} {snapshot['structure']} "
                            f"H={high_text} L={low_text} BOS={bos_text} "
                            f"RETEST={retest_text} EVENT={snapshot['structure_event']}"
                        )
                        _market_structure_last_logged[timeframe] = candle_key

                if structure_log_parts:
                    log_msg(
                        "      [STRUCTURE] " + " | ".join(structure_log_parts),
                        "trade",
                    )

            zone_params_m5 = (
                get_atr_scaled_params(df_m5_closed)
                if len(df_m5_closed) >= 15
                else atr_params
            )
            zone_params_m15 = (
                get_atr_scaled_params(df_m15_closed)
                if df_m15_closed is not None and len(df_m15_closed) >= 15
                else atr_params
            )

            if _stale_tracker['count'] >= 2:
                cached_regime = _regime_tracker['last_stable']
                if cached_regime is None:
                    regime, _r_m5, _r_m15, _vol_ratio, _reg_conf = (
                        'MIXED', trend, t15, 1.0, 0.5
                    )
                else:
                    regime, _r_m5, _r_m15, _vol_ratio, _reg_conf = cached_regime
            elif ENABLE_REGIME_DETECT:
                regime_df_m15 = df_m15_closed if ENABLE_M15_TREND else None

                _m1_src_for_regime = (
                    locals().get('df_closed')
                    or locals().get('df_m1_closed')
                    or locals().get('df')
                )
                regime, _r_m5, _r_m15, _vol_ratio, _reg_conf = detect_market_regime(
                    df_m5_closed, regime_df_m15, df_m1=_m1_src_for_regime
                )
            else:
                regime, _r_m5, _r_m15, _vol_ratio, _reg_conf = 'MIXED', trend, t15, 1.0, 0.5
            if _stale_tracker['count'] == 0:
                _regime_tracker['last_stable'] = (
                    regime, _r_m5, _r_m15, _vol_ratio, _reg_conf
                )
            if _meta_brain is not None and _stale_tracker['count'] == 0:
                _meta_brain.observe_market_tick(regime)
            log_msg(f"      Regime: {regime} (score={_reg_conf:.2f}, vol={_vol_ratio:.2f}x) | Session: {session}")

            # v13: DISCOVERY cycle (shadow classify)
            if DISCOVERY_ENABLED:
                try:
                    _v13_df = locals().get('df')
                    if _v13_df is None:
                        for _n in ('df_m1_closed', 'df_closed', 'df_m1'):
                            _v13_df = locals().get(_n)
                            if _v13_df is not None and hasattr(_v13_df, 'columns'):
                                break
                    if _v13_df is not None:
                        _v13_mom = locals().get('momentum_metrics') or locals().get('momentum') or {}
                        _v13_discovery_cycle(
                            _v13_df, _v13_mom,
                            locals().get('regime', 'MIXED'),
                            locals().get('session', 'UNKNOWN'),
                            scan_context if 'scan_context' in dir() else {},
                        )
                except NameError:
                    pass
                except Exception as _v13_e:
                    log_msg(f"      WARN v13: {_v13_e}", "warning")

            # v5.1: FLOW cycle (safe lookup + throttle 60s)
            try:
                import time as _v5_t
                _v5_df = None
                for _v5_name in ('df_m1_closed', 'df_closed', 'df_m1', 'df'):
                    _v5_cand = locals().get(_v5_name)
                    if _v5_cand is not None and hasattr(_v5_cand, 'columns') and len(_v5_cand) >= 20:
                        _v5_df = _v5_cand
                        break
                _v5_now = _v5_t.time()
                _v5_last = globals().get('_v5_flow_last_ts', 0)
                if FLOW_DISCOVERY_ENABLED and _v5_df is not None and (_v5_now - _v5_last) >= 60:
                    globals()['_v5_flow_last_ts'] = _v5_now
                    _v5_last_row = locals().get('last')
                    _v5_px = float(_v5_last_row['close']) if _v5_last_row is not None else None
                    _v5_sess = locals().get('session', 'UNKNOWN')
                    _v5_reg = locals().get('regime', 'MIXED')
                    _v5_asset = globals().get('TRADING_ASSET', 'EURUSD')
                    if _v5_px is not None:
                        _v5_sig = _v5_flow_cycle(_v5_df, _v5_px, _v5_sess, _v5_reg, _v5_asset)
                        if _v5_sig:
                            if isinstance(scan_context, dict):
                                scan_context['_v5_flow_signal'] = _v5_sig
                            # v11: track flow signal cho shadow learning
                            if _flow_tracker is not None:
                                try:
                                    _flow_tracker.track(
                                        _v5_sig,
                                        current_price=_v5_px,
                                        session=_v5_sess,
                                        regime=_v5_reg,
                                        expiry_sec=120,
                                    )
                                except Exception:
                                    pass
                            _fp = _v5_sig.get('pattern_id', '?')
                            _fd = _v5_sig.get('direction', '').upper()
                            _fs = float(_v5_sig.get('strength', 0.5))
                            _fl = bool(_v5_sig.get('is_live', False))
                            if _fl:
                                log_msg(f'      FLOW-LIVE {_fp} {_fd} (strength={_fs:.2f})', 'trade')
                            else:
                                log_msg(f'      FLOW-SHADOW {_fp} {_fd} (strength={_fs:.2f})', 'trade')
            except NameError:
                pass
            except Exception as _fe:
                log_msg(f'      WARN FLOW-SYS {_fe}', 'warning')



            if current_from is not None and current_from == _last_processed_candle_from['ts']:
                log_msg("      Candle unchanged")
                wait_until_next_minute(dashboard)
                continue
            _last_processed_candle_from['ts'] = current_from

            # === v8.7.R2: ATR-Norm + Exhaustion detection ===
            m1_strength = (
                _get_trend_strength(df)
                if ENABLE_ATR_NORMALIZED_CONFLUENCE else 0.0
            )
            m5_strength = (
                _get_trend_strength(df_m5_closed)
                if ENABLE_ATR_NORMALIZED_CONFLUENCE else 0.0
            )
            m15_strength = (
                _get_trend_strength(df_m15_closed)
                if ENABLE_ATR_NORMALIZED_CONFLUENCE and df_m15_closed is not None
                else 0.0
            )

            if ENABLE_ATR_NORMALIZED_CONFLUENCE:
                log_msg(
                    f"      📊 [ATR-NORM] M1={m1_strength:.1f} "
                    f"M5={m5_strength:.1f} M15={m15_strength:.1f} ATR units",
                    "trade"
                )

            m15_extended = False
            m5_compressed = False
            compression_ratio = 0.0
            if ENABLE_EXHAUSTION_REVERSAL and df_m15_closed is not None:
                m15_extended = _is_m15_extended(df_m15_closed)
                m5_compressed, compression_ratio = _is_m5_compressed_in_m15(
                    df_m5_closed, df_m15_closed
                )
                if m15_extended and m5_compressed:
                    log_msg(
                        f"      🎯 [EXHAUSTION-REVERSAL] M15 extended + "
                        f"M5 compressed (ratio={compression_ratio:.2f}) "
                        f"→ reversal setup detected",
                        "trade"
                    )

            with _phase("zones"):
                zone_mgr.tolerance_minor = max(atr_params['zone_tol_minor'], 0.00012)
                zone_mgr.tolerance_major = max(atr_params['zone_tol_major'], 0.0003)
                zone = zone_mgr.update(df)
                zone_mgr_m5.tolerance_minor = zone_params_m5['zone_tol_minor']
                zone_mgr_m5.tolerance_major = zone_params_m5['zone_tol_major']
                zone_m5 = zone_mgr_m5.update(df_m5_closed)
                zone_m15 = None
                if (
                    ENABLE_M15_ZONE_SYSTEM
                    and df_m15_closed is not None
                    and len(df_m15_closed) >= 3
                ):
                    zone_mgr_m15.tolerance_minor = zone_params_m15['zone_tol_minor']
                    zone_mgr_m15.tolerance_major = zone_params_m15['zone_tol_major']
                    zone_m15 = zone_mgr_m15.update(df_m15_closed)

            _emit_trade_debug_event("market_observation", scan_context, asset=TRADING_ASSET,
                            timeframe_seconds=CANDLE_TIME, candle_timestamp=current_from,
                            market_status=asset_status, weekend_observation=weekend_observation,
                            orders_allowed=will_trade,
                            scan_started_late=scan_started_late,
                            scan_start_second=now.second,
                            m5_candle_position=m5_position,
                            m5_boundary_live_trade_skipped=skip_live_trade_m5_slot,
                            candle={k: last[k] for k in ("open","high","low","close") if k in last},
                            previous_candle={k: prev[k] for k in ("open","high","low","close") if k in prev},
                            trend_m5=trend, sideways_m5=sideways, trend_m15=t15, sideways_m15=s15,
                            regime=regime, volatility_ratio=_vol_ratio, session=session)

            with _phase("pa_scan"):
                pa_patterns = scan_all_pa_patterns(
                    df,
                    tweezer_tol=atr_params['tweezer_tol'],
                    strat_target_pips=atr_params['strat_target_pips'],
                )
            _candle_dir_hint = 'call' if float(last['close']) >= float(last['open']) else 'put'
            _early_tick_8s = tick_tracker.analyze_last_closed_candle(_candle_dir_hint, window_sec=8.0)
            # v8.17 SURGE-REJ-AUDIT (LOG-ONLY)
            try:
                if isinstance(_early_tick_8s, dict) and _early_tick_8s.get("available"):
                    _sr_surge = bool(_early_tick_8s.get("surge", False))
                    _sr_rej = float(_early_tick_8s.get("close_rejection_pips", 0.0) or 0.0)
                    _sr_push = float(_early_tick_8s.get("aligned_push_pips", 0.0) or 0.0)
                    if _sr_surge and _sr_rej >= 0.25:
                        log_msg(f"      🔬 [SURGE-REJ-AUDIT] surge=True + rej={_sr_rej:.2f}p >= 0.25p push={_sr_push:+.2f}p → WOULD_EXTRA_BONUS=True", "trade")
            except Exception as _sr_err:
                log_msg(f"      ⚠️ [SURGE-REJ-AUDIT] error: {_sr_err}", "warning")

            globals()['_prev_candle_tick_8s'] = _early_tick_8s
            pa_summary = _format_pa_pattern_summary(pa_patterns)
            scan_context["patterns"] = list(pa_patterns)
            scan_context["pattern"] = next(iter(pa_patterns), None)
            log_pattern_scan(
                scan_context,
                pa_patterns,
                session=session,
                regime=regime,
                entry_price=float(last['close']),
                strong_patterns=STRONG_REVERSAL_PATTERNS,
                no_vote_patterns=NO_VOTE_PATTERNS,
            )

            _asia_pre_sig = _evaluate_asia_session_channel(df, None, None, PIP_SIZE) if session == "ASIA" else None
            _asia_pre_dir = _asia_pre_sig.get("direction") if isinstance(_asia_pre_sig, dict) else None
            if not is_valid_signal_candle(df) and not _asia_pre_dir and not (globals().get('HIGH_FREQ_M1_MODE') and abs(float(last['close']) - float(last['open'])) >= 0.20 * PIP_SIZE):
                _emit_gate_event(
                    scan_context,
                    "CANDLE_QUALITY",
                    "block",
                    "flat/Doji/Spinning Top candle",
                )
                reason = "flat/Doji/Spinning Top candle"
                log_msg(f"      ⛔ [CANDLE-QUALITY] {reason} → skip", "warning")
                log_msg(f"      [PA-ANALYSIS-ONLY] {pa_summary}", "trade")
                wait_until_next_minute(dashboard, signal_reason=reason)
                continue
            else:
                _emit_gate_event(
                    scan_context,
                    "CANDLE_QUALITY",
                    "pass",
                    "signal candle passed candle-quality checks",
                )

            if check_gap(df):
                _emit_gate_event(scan_context, "GAP", "block", "gap candle detected")
                reason = "gap candle detected"
                log_msg(f"      ⛔ [GAP] {reason} → skip", "warning")
                log_msg(f"      [PA-ANALYSIS-ONLY] {pa_summary}", "trade")
                wait_until_next_minute(dashboard, signal_reason=reason)
                continue
            else:
                _emit_gate_event(scan_context, "GAP", "pass", "no gap candle detected")

            _last_sideways_diag = None
            if ENABLE_M1_SIDEWAYS_DETECTION:
                _sw_cfg_auto = dict(M1_SIDEWAYS_CONFIG)
                _atr_p = float(atr_params.get('atr_pips', 1.0))
                _sw_cfg_auto['tight_box_pips'] = round(max(2.0, min(4.0, _atr_p * 2.2)), 2)  # v8.15 FIX-3b
                if session in ('ASIA', 'LATE_NY'):
                    _sw_cfg_auto['tight_box_pips'] = min(_sw_cfg_auto['tight_box_pips'], 1.6)
                _sideways = check_m1_sideways(df, config=_sw_cfg_auto)
                _last_sideways_diag = _sideways

            box_event = None
            if ENABLE_TIGHT_BOX_BREAKOUT_TRACKER and _tight_box_tracker is not None:
                box_event = _tight_box_tracker.update(df, current_from)
                if "_TB_CFG_LOGGED" not in globals():
                    globals()["_TB_CFG_LOGGED"] = True
                    try:
                        _tbc = _tight_box_tracker
                        _tbc_attrs = {k: getattr(_tbc, k, "?") for k in ("max_range_pips","lookback","pips","range_pips") if hasattr(_tbc, k)}
                        log_msg(f"      🔧 [TB-CONFIG-DUMP] attrs={_tbc_attrs} df_len={len(df) if hasattr(df,'__len__') else '?'}", "info")
                    except Exception as _tbc_e:
                        log_msg(f"      ⚠️ [TB-CONFIG-DUMP] error: {_tbc_e}", "warning")

                log_msg(f"      🔍 [TB-DEBUG] box_event={box_event!r} type={type(box_event).__name__}", "info")

                # v8.17 TB-AUDIT (NO BEHAVIOR CHANGE): log tight box + EMA20/50 as auxiliary context
                try:
                    if box_event is not None:
                        _tb_is  = box_event.get("is_tight_box")  if isinstance(box_event, dict) else getattr(box_event, "is_tight_box", False)
                        _tb_rng = box_event.get("range_pips", 0)  if isinstance(box_event, dict) else getattr(box_event, "range_pips", 0)
                        _tb_dir = box_event.get("breakout_dir", "NONE") if isinstance(box_event, dict) else getattr(box_event, "breakout_dir", "NONE")
                        _tb_lb  = box_event.get("lookback", 0)    if isinstance(box_event, dict) else getattr(box_event, "lookback", 0)
                        log_msg(
                            f"      🔒 [TIGHT-BOX-AUDIT] is_tight={_tb_is} range={_tb_rng:.2f}p "
                            f"breakout={_tb_dir} lookback={_tb_lb}",
                            "info",
                        )
                        if _tb_is and _tb_dir in ("UP", "DOWN"):
                            log_msg(
                                f"      🔥 [TIGHT-BOX-BREAKOUT] {_tb_dir} confirmed → would_add_zone_star=+1 (audit only)",
                                "trade",
                            )
                except Exception as _tb_err:
                    log_msg(f"      ⚠️ [TIGHT-BOX-AUDIT] error: {_tb_err}", "warning")

                # v8.17 EMA-AUDIT (NO BEHAVIOR CHANGE): log EMA20/50 as auxiliary factor
                try:
                    _ema_avail = (
                        hasattr(df, "iloc") and hasattr(df, "columns")
                        and "close" in df.columns and len(df) >= 50
                    )
                    if _ema_avail:
                        _ema20 = df["close"].ewm(span=20, adjust=False).mean().iloc[-1]
                        _ema50 = df["close"].ewm(span=50, adjust=False).mean().iloc[-1]
                        _px_now = df["close"].iloc[-1]
                        _ema_trend = "UP" if _ema20 > _ema50 else ("DOWN" if _ema20 < _ema50 else "FLAT")
                        _px_vs_e20 = "ABOVE" if _px_now > _ema20 else ("BELOW" if _px_now < _ema20 else "AT")
                        _gap20_p = (_px_now - _ema20) * 10000
                        _gap50_p = (_px_now - _ema50) * 10000
                        log_msg(
                            f"      📈 [EMA-AUDIT] px={_px_now:.5f} ema20={_ema20:.5f} ema50={_ema50:.5f} "
                            f"| e20_vs_e50={_ema_trend} px_vs_e20={_px_vs_e20} "
                            f"| gap20={_gap20_p:+.2f}p gap50={_gap50_p:+.2f}p",
                            "info",
                        )
                    else:
                        _ema_n = len(df) if hasattr(df, "__len__") else 0
                        log_msg(f"      📈 [EMA-AUDIT] unavailable (len={_ema_n}<50)", "info")
                except Exception as _ema_err:
                    log_msg(f"      ⚠️ [EMA-AUDIT] error: {_ema_err}", "warning")

                # v8.15 FIX-3a: log tracker activity
                if box_event is not None:
                    try:
                        _tb_str = str(box_event)[:200]
                    except Exception:
                        _tb_str = "<?>"
                    log_msg(f"      🔒 [TIGHT-BOX] event={_tb_str}", "info")

                # v8.12: BOX TRACKER VISIBILITY
                if box_event:
                    _ev = box_event.get('event')
                    if _ev == 'armed':
                        log_msg(
                            f"📦 [BOX-ARMED] box=[{box_event['box_low']:.5f}, "
                            f"{box_event['box_high']:.5f}] "
                            f"box={box_event.get('box_pips',0):.2f}p "
                            f"atr={box_event.get('atr_pips',0):.2f}p "
                            f"ratio={box_event.get('ratio',0):.2f}",
                            "trade"
                        )
                    elif _ev == 'breakout':
                        log_msg(
                            f"🚀 [BOX-BREAKOUT] {box_event['direction'].upper()} "
                            f"body={box_event['body_pips']:.2f}p "
                            f"atr={box_event['atr_pips']:.2f}p "
                            f"box=[{box_event['box_low']:.5f}, {box_event['box_high']:.5f}]",
                            "trade"
                        )

                        # ─── GUARD: reject breakout yếu (body < 80% box) ───
                        _body_chk = float(box_event.get('body_pips', 0) or 0)
                        _atr_chk = float(box_event.get('atr_pips', 0) or 0)
                        _bh_chk = float(box_event.get('box_high', 0) or 0)
                        _bl_chk = float(box_event.get('box_low', 0) or 0)
                        _bw_chk = (_bh_chk - _bl_chk) * 10000.0
                        _body_ok = (_bw_chk <= 0) or (_body_chk >= _bw_chk * 0.45) or (_atr_chk > 0 and _body_chk >= _atr_chk * 0.60)

                        if not _body_ok:
                            log_msg(
                                f"      🔒 [BOX-BODY-REJECT] body={_body_chk:.2f}p (box={_bw_chk:.2f}p, atr={_atr_chk:.2f}p) → skip",
                                "warning",
                            )
                        else:
                            if isinstance(scan_context, dict):
                                scan_context['_pending_box_breakout'] = str(box_event['direction']).lower()
                    elif _ev == 'expired':
                        log_msg(
                            f"📦 [BOX-EXPIRED] bars_held={box_event['bars_held']}",
                            "trade"
                        )

                if box_event and box_event.get('event') == 'breakout':
                    # ─── Khởi tạo tường minh ở đầu block ───
                    _blocked = None
                    _failed_layers = []
                    _should_block = False
                    reason = ""
                    _layer = {}

                    # Miễn trừ consolidation/tight_box tại chính nến xác nhận breakout hợp lệ
                    _is_valid_tb_brk = isinstance(scan_context, dict) and bool(scan_context.get('_pending_box_breakout'))
                    if isinstance(_sideways, dict) and not _sideways.get('ok', True) and not _is_valid_tb_brk:
                        _blocked = _sideways.get('blocked_by')
                        _layer = (_sideways.get('layers') or {}).get(_blocked, {})
                        reason = (
                            _layer.get('structure')
                            or _layer.get('reason')
                            or _layer
                        )
                        _should_block = _should_block_m1_sideways(
                            M1_SIDEWAYS_MODE, _blocked
                        )
                        _failed_layers = _sideways.get(
                            'failed_layers', [_blocked]
                        )
                        _emit_gate_event(
                            scan_context,
                            f"M1_SIDEWAYS_{str(_blocked).upper()}",
                            "block" if _should_block else "shadow",
                            f"{_blocked} detected: {reason}",
                            would_block=True,
                            mode=M1_SIDEWAYS_MODE,
                            failed_layers=_failed_layers,
                        )

                    # ─── Dùng trực tiếp biến, KHÔNG dùng locals() ───
                    if _should_block:
                        log_msg(
                            f"      ⛔ [M1-SIDEWAYS-{str(_blocked).upper()}] "
                            f"{reason} → skip",
                            "warning",
                        )
                        wait_until_next_minute(dashboard)
                        continue

                    # ─── Chỉ log khi thực sự có sideways check ───
                    if _blocked is not None:
                        log_msg(
                            f"      📊 [M1-SIDEWAYS-LOG] "
                            f"mode={M1_SIDEWAYS_MODE} would block by "
                            f"{_blocked} | failed={_failed_layers} | "
                            f"layers={(_sideways or {}).get('layers', {})}",
                            "trade",
                        )
                else:
                    _layers = _sideways['layers']
                    log_msg(
                        f"      ✅ [M1-OK] "
                        f"range={_layers['consolidation'].get('range_pips', '?')}p "
                        f"consistency={_layers['chop'].get('consistency', '?')} "
                        f"struct={_layers['swing'].get('structure', '?')} "
                        f"box={_layers['tight_box'].get('box_pips', '?')}p "
                        f"BBW={_layers['bb_squeeze'].get('current_width_pct', '?')}%",
                        "trade",
                    )
                    _emit_gate_event(
                        scan_context,
                        "M1_SIDEWAYS",
                        "pass",
                        "all layers OK",
                    )
            else:
                _emit_gate_event(
                    scan_context,
                    "M1_SIDEWAYS",
                    "pass",
                    "M1 sideways detection disabled",
                    evaluated=False,
                )

            _cal_block, _cal_dist_min, _cal_reason = False, 999.0, "clear"
            try:
                _cal_block, _cal_dist_min, _cal_reason = get_news_calendar_guard().check()
            except Exception:
                pass
            if _cal_block:
                _emit_gate_event(scan_context, "PRE_NEWS_CALENDAR", "block", _cal_reason)
                log_msg(f"      ⛔ [PRE-NEWS-GUARD] {_cal_reason} → tạm dừng vào lệnh tránh bão tin", "warning")
                wait_until_next_minute(dashboard, signal_reason=_cal_reason)
                continue

            has_news, news_pips, news_idx = is_after_news(
                df, threshold=atr_params['news_range_threshold'])
            if has_news:
                _emit_gate_event(
                    scan_context,
                    "NEWS",
                    "block",
                    f"news cooldown: -{news_idx}, range {news_pips:.0f} pips",
                )
                reason = f"news cooldown: -{news_idx}, range {news_pips:.0f} pips"
                log_msg(f"      ⛔ [NEWS-COOLDOWN] {reason} → skip", "warning")
                log_msg(f"      [PA-ANALYSIS-ONLY] {pa_summary}", "trade")
                wait_until_next_minute(dashboard, signal_reason=reason)
                continue
            else:
                _emit_gate_event(scan_context, "NEWS", "pass", "no active news cooldown")

            chart_zone_grid = zone_mgr.get_grid(float(last["close"]))
            m15_zone_price = (
                float(df_m15_closed.iloc[-1]['close'])
                if df_m15_closed is not None and len(df_m15_closed)
                else float(last["close"])
            )
            if ENABLE_M15_ZONE_SYSTEM:
                chart_zone_grid += zone_mgr_m15.get_grid(m15_zone_price)
            dashboard.update(chart_zones=[
                {"value": float(v), "label": lbl, "type": zt}
                for v, lbl, zt, _tol in chart_zone_grid
            ])
            nearest_lbl = zone.get('nearest_label') or '?'
            nearest_val = zone.get('nearest') or 0.0
            nearest_type = zone.get('nearest_type') or '?'
            tf_tag = "M1/M5" if nearest_type == 'minor' else "M15" if nearest_type == 'big' else "?"
            log_msg(f"      Zone: {zone['state']} | Nearest: {nearest_lbl} @ {nearest_val:.5f} [{tf_tag}]")

            touched_zones_list = zone.get('touched_zones', [])
            zone_for_stars = dict(zone)
            zone_for_stars['touched_zones'] = (
                list(touched_zones_list) + zone_m5.get('touched_zones', [])
            )
            zone_for_stars['at_m5_zone'] = zone_m5.get('at_m1_zone', False)
            zone_stars_early, zone_is_edge_early, m1_at_early, m5_at_early = \
                _get_zone_stars_early(zone_for_stars, current_from, _middle_zone_log_tracker)

            if touched_zones_list:
                for lbl, ltype, zval in touched_zones_list:
                    ztf = "M15" if ltype == 'big' else "M1"
                    log_msg(f"      Candle touched [{ztf}] {lbl} @ {zval:.5f}")
            else:
                log_msg("      Candle did not touch any zone (strict)")

            for lbl, ltype, zval in zone.get('near_zones', []):
                ztf = "M15" if ltype == 'big' else "M1"
                dist_pips = abs(last['close'] - zval) / PIP_SIZE
                log_msg(f"      Candle near [{ztf}] {lbl} @ {zval:.5f} ({dist_pips:.1f} pips)")

            for timeframe, timeframe_zone in (('M5', zone_m5), ('M15', zone_m15)):
                if timeframe_zone:
                    for lbl, _ltype, zval in timeframe_zone.get('touched_zones', []):
                        log_msg(
                            f"      Candle touched [{timeframe}] {lbl} @ {zval:.5f}",
                            "trade",
                        )
                    timeframe_df = df_m5_closed if timeframe == 'M5' else df_m15_closed
                    timeframe_close = (
                        float(timeframe_df.iloc[-1]['close'])
                        if timeframe_df is not None and len(timeframe_df)
                        else float(last['close'])
                    )
                    for lbl, _ltype, zval in timeframe_zone.get('near_zones', []):
                        dist_pips = abs(timeframe_close - zval) / PIP_SIZE
                        log_msg(
                            f"      Zone near [{timeframe}] {lbl} @ {zval:.5f} "
                            f"({dist_pips:.1f} pips)",
                            "trade",
                        )
                    if timeframe_zone.get('reason'):
                        log_msg(
                            f"      [{timeframe} zone] {timeframe_zone['reason']}",
                            "trade",
                        )

            if zone.get('reason'):
                log_msg(f"      {zone['reason']}")
            _radar_info = _build_early_market_narrative(
                df, zone, atr_params, session, regime,
                scan_context.get('_v5_flow_signal') if isinstance(scan_context, dict) else None,
                zm=zone_mgr,
                df_m5_c=df_m5_closed,
                df_m15_c=df_m15_closed,
            )
            scan_context['_radar_stance'] = _radar_info.get('stance')
            scan_context['_radar_fav_dir'] = _radar_info.get('fav_dir')
            log_msg(f"      🔭 [RADAR-CONTEXT] [{_radar_info['stance']}] {_radar_info['plan']}", "trade")
            _instinct = _read_live_market_instinct(df, atr_params.get("atr_pips", 1.0), PIP_SIZE)
            scan_context["_market_instinct"] = _instinct
            log_msg(f"      🧠🌊 [MARKET-INSTINCT] [{_instinct['mode']}] {_instinct['detail']}", "trade")
            _tl_info = analyze_dynamic_trendlines(df, lookback=40, tol_pips=0.55)
            scan_context['_tl_info'] = _tl_info
            dashboard.update(chart_trendlines=_tl_info.get('lines', []))
            if _tl_info.get('signal'):
                log_msg(f"      📐 [TRENDLINE] [{_tl_info['event']}] {_tl_info['detail']} -> {_tl_info['signal'].upper()}", "trade")
            elif _tl_info.get('lines'):
                _tl_desc = ", ".join(f"{ln['id']}@{ln['points'][-1]['value']:.5f}" for ln in _tl_info['lines'] if ln.get('points'))
                log_msg(f"      📐 [TRENDLINE-WATCH] Đang vẽ: {_tl_desc}", "trade")

            if pv:
                ok, reason = _validate_price_candle(
                    pv, last.to_dict(), CANDLE_TOLERANCE_PIPS
                )
                if not ok:
                    _emit_gate_event(
                        scan_context,
                        "PRICE_VALIDATOR",
                        "block",
                        reason,
                    )
                    log_msg(f"      ⛔ [PRICE-VALIDATOR] {reason} → skip", "warning")
                    log_msg(f"      [PA-ANALYSIS-ONLY] {pa_summary}", "trade")
                    wait_until_next_minute(
                        dashboard, signal_reason=f"Price validation failed: {reason}"
                    )
                    continue
                _emit_gate_event(
                    scan_context,
                    "PRICE_VALIDATOR",
                    "pass",
                    "candle price validation passed",
                )
            else:
                _emit_gate_event(
                    scan_context,
                    "PRICE_VALIDATOR",
                    "pass",
                    "price validator is unavailable or disabled",
                    evaluated=False,
                )

            sig369 = {}
            strategy_name_369 = ""
            reason369 = ""
            if sideways and ENABLE_FAKEY and len(df) >= 3:
                sig369, reason369 = evaluate_369_fakey(
                    cfg369, last.to_dict(), df.iloc[-2].to_dict(), df.iloc[-3].to_dict())
                strategy_name_369 = "369-Fakey"
            elif trend != 0:
                _z30_atr_tol_p = max(1.5, min(4.5, float(atr_params['atr_pips']) * 2.0))
                sig369, reason369 = evaluate_369_pinbar(
                    cfg369, last.to_dict(), prev.to_dict(), trend, atr_pips=atr_params['atr_pips'])
                if reason369 and "not touch z30" in reason369:
                    reason369 += f" [ATR14={atr_params['atr_pips']}p, scale_max={_z30_atr_tol_p:.1f}p]" 
                strategy_name_369 = "369-Pinbar"
            else:
                reason369 = "M5 flat"

            dir369 = normalize_direction(sig369.get('Direction')) if sig369 else None
            if sig369 and not dir369:
                log_msg(f"      {strategy_name_369 or '369'}: {reason369 or 'no direction'}")
                sig369 = {}

            if pattern_spinning_top(df) == 999:
                _emit_gate_event(
                    scan_context,
                    "SPINNING_TOP",
                    "block",
                    "Spinning Top candle",
                )
                reason = "Spinning Top candle"
                log_msg(f"      ⛔ [SPINNING-TOP] {reason} → skip", "warning")
                log_msg(f"      [PA-ANALYSIS-ONLY] {pa_summary}", "trade")
                wait_until_next_minute(dashboard, signal_reason=reason)
                continue
            else:
                _emit_gate_event(
                    scan_context,
                    "SPINNING_TOP",
                    "pass",
                    "no Spinning Top candle",
                )

            if skip_live_trade_m5_slot:
                log_msg(
                    f"      [M5-ANALYSIS-ONLY] M{m5_position} candle patterns scanned; "
                    "live trade remains disabled",
                    "trade",
                )
            if shadow is not None and shadow_loop is not None:
                shadow_signals = []
                for pattern_name, pattern_direction in pa_patterns.items():
                    if (
                        pattern_name not in SHADOW_ENABLED_PATTERNS
                        or pattern_name in NO_VOTE_PATTERNS
                    ):
                        continue
                    direction = normalize_direction(pattern_direction)
                    if direction is not None:
                        shadow_signals.append((pattern_name, direction))
                if isinstance(_early_tick_8s, dict) and _early_tick_8s.get("available"):
                    if float(_early_tick_8s.get("aligned_push_pips", 0.0) or 0.0) >= 0.30 and float(_early_tick_8s.get("velocity_ratio", 0.0) or 0.0) >= 0.85 and float(_early_tick_8s.get("close_rejection_pips", 0.0) or 0.0) <= 0.05:
                        shadow_signals.append(("Tick8s_Golden", _candle_dir_hint))
                if strategy_name_369 == "369-Pinbar" and dir369:
                    direction = normalize_direction(dir369)
                    if direction is not None:
                        shadow_signals.append((strategy_name_369, direction))

                if _is_shadow_market_available(
                    asset_status,
                    weekend_observation,
                    ENABLE_ASSET_CHECK,
                ):
                    shadow_context = {
                        "session": session,
                        "regime": regime,
                        "zone_stars": zone_stars_early,
                        "zone_is_edge": zone_is_edge_early,
                        "trend_m5": trend,
                        "trend_m15": t15,
                        "sideways": sideways,
                        "sideways_m15": s15,
                        "vol_ratio": _vol_ratio,
                        "sim_vec": _compute_sim_features(
                            df=df,
                            last=last,
                            atr_params=atr_params,
                            zone=zone,
                            m5_strength=m5_strength,
                            m15_strength=m15_strength,
                            tick_info=_early_tick_8s,
                        ),
                    }
                    for pattern_name, direction in shadow_signals:
                        same_direction_pa = [
                            name
                            for name, pattern_direction in pa_patterns.items()
                            if pattern_direction == direction
                            and name not in NO_VOTE_PATTERNS
                        ]
                        signal_context = {
                            **shadow_context,
                            "pa_count": _count_independent_pa(same_direction_pa),
                        }
                        shadow_loop.call_soon_threadsafe(
                            shadow.submit,
                            ShadowSignal(
                                pattern=pattern_name,
                                direction=direction,
                                entry_price=float(last["close"]),
                                expiry_sec=TRADE_EXPIRY_SECONDS,
                                zone=str(zone.get("nearest_label") or ""),
                                context=signal_context,
                            ),
                        )
                elif shadow_signals:
                    log_msg(
                        f"      ⛔ [SHADOW-MARKET] availability={asset_status}, "
                        f"weekend_observation={weekend_observation} → skip",
                        "warning",
                    )
            log_msg(f"      PA: {pa_summary}")
            try:
                _evolver = get_pattern_evolver()
                _prev_el = set((getattr(_evolver, "state", {}) or {}).get("elite_pa") or [])
                _prev_qu = set((getattr(_evolver, "state", {}) or {}).get("quarantine_pa") or [])
                _evolver.evaluate(kb=_knowledge_brain, flow_router=_flow_router)
                _now_el = set((getattr(_evolver, "state", {}) or {}).get("elite_pa") or [])
                _now_qu = set((getattr(_evolver, "state", {}) or {}).get("quarantine_pa") or [])
                if _now_el - _prev_el:
                    log_msg(f"      🧬🏆 [EVOLVER-PROMOTE] Thăng hạng Elite PA (trọng số ×1.30): {sorted(_now_el - _prev_el)}", "trade")
                if _now_qu - _prev_qu:
                    log_msg(f"      🧬⚠️ [EVOLVER-QUARANTINE] Đưa vào cách ly tự sửa (trọng số ×0.70): {sorted(_now_qu - _prev_qu)}", "warning")
                _ev_push = float(_early_tick_8s.get("aligned_push_pips", 0.0)) if isinstance(_early_tick_8s, dict) else 0.0
                _ev_zone_or_radar = zone_is_edge_early or str(scan_context.get("_radar_stance") or "").startswith("THUAN_SONG_")
                _filtered_pa, _elite_pa_hits = _evolver.filter_and_boost_pa(
                    pa_patterns, session, regime, _ev_zone_or_radar, _ev_push
                )
                pa_patterns = _filtered_pa
                if _elite_pa_hits:
                    _ep_str = ", ".join(f"{p}({wr:.0%}/n={n})" for p, wr, n in _elite_pa_hits)
                    log_msg(f"      [EVOLVER-ELITE-PA] Priority high-WR pattern: {_ep_str}", "trade")
                    scan_context["_evolver_elite_pa"] = True
            except Exception as _ev_err:
                logging.warning(f"[EVOLVER] PA hook error: {_ev_err}")
            if isinstance(_early_tick_8s, dict) and _early_tick_8s.get("available"):
                log_msg(
                    f"      ⚡ [TICK-8S-SCAN] samples={_early_tick_8s.get('samples', 0)} | "
                    f"push={_early_tick_8s['aligned_push_pips']:+.2f}p | "
                    f"vel={_early_tick_8s['velocity_ratio']:.2f}x | "
                    f"rej={_early_tick_8s['close_rejection_pips']:.2f}p",
                    "trade",
                )

            all_signals = []
            if dir369:
                all_signals.append((strategy_name_369, dir369, '369'))
            for name, pdir in pa_patterns.items():
                all_signals.append((name, pdir, 'PA'))

            br_signal, br_reason = evaluate_break_and_retest(df, zone, trend)
            if br_signal:
                log_msg(f"      🎯 BREAK & RETEST: {br_reason} -> {br_signal.upper()}")
                all_signals.append(("BreakRetest", br_signal, 'PA'))

            # Tự động kích hoạt tín hiệu độc lập khi TightBoxBreakoutTracker xác nhận BREAKOUT hợp lệ
            _tb_pending_dir = scan_context.get('_pending_box_breakout') if isinstance(scan_context, dict) else None
            if _tb_pending_dir in ('call', 'put') and not any(s[0] == 'TightBox_BreakRetest' and s[1] == _tb_pending_dir for s in all_signals):
                all_signals.append(('TightBox_BreakRetest', _tb_pending_dir, 'PA'))
                log_msg(f"      📦🚀 [BOX-BREAKOUT-TRIGGER] Tự kích hoạt tín hiệu phá hộp -> TightBox_BreakRetest ({_tb_pending_dir.upper()})", "trade")


            # Tự động kích hoạt tín hiệu độc lập khi Dynamic Trendline xác nhận chạm bật / phá vỡ
            _tl_sig_obj = scan_context.get('_tl_info') if isinstance(scan_context, dict) else None
            if isinstance(_tl_sig_obj, dict) and _tl_sig_obj.get('signal') in ('call', 'put'):
                _tl_d = _tl_sig_obj['signal']
                if not any(s[0] == 'BreakRetest' and s[1] == _tl_d for s in all_signals):
                    all_signals.append(('BreakRetest', _tl_d, 'PA'))
                    log_msg(f"      📐🚀 [TRENDLINE-TRIGGER] Tự kích hoạt tín hiệu Trendline [{_tl_sig_obj.get('event')}] -> {_tl_d.upper()}", "trade")

            # Kích hoạt ASIA-SESSION-CHANNEL chạy song song TICK-8S trong phiên Á (07:00 - 14:00 VN)
            if session == "ASIA":
                _asia_ch_sig = _evaluate_asia_session_channel(df, zone, _early_tick_8s, PIP_SIZE)
                if isinstance(_asia_ch_sig, dict) and _asia_ch_sig.get("watch"):
                    log_msg(f"      🌏 [ASIA-CHANNEL-WATCH] {_asia_ch_sig['watch']}", "trade")
                if isinstance(_asia_ch_sig, dict) and _asia_ch_sig.get("direction") in ("call", "put"):
                    _ac_dir = _asia_ch_sig["direction"]
                    _ac_pat = _asia_ch_sig["pattern"]
                    if not any(s[0] == _ac_pat and s[1] == _ac_dir for s in all_signals):
                        all_signals.append((_ac_pat, _ac_dir, "PA"))
                    scan_context["_asia_channel_hit"] = _ac_dir
                    scan_context["_force_2m_expiry"] = True
                    log_msg(f"      🌏🎯 [ASIA-CHANNEL] {_asia_ch_sig['reason']} -> {_ac_dir.upper()} (Expiry 2m)", "trade")

            if isinstance(scan_context.get('_golden_ob_match'), dict):
                _gm = scan_context['_golden_ob_match']
                _gmd = _gm['direction']
                if not any(s[0] == 'OrderBlock' and s[1] == _gmd for s in all_signals):
                    all_signals.append(('OrderBlock', _gmd, 'PA'))
                    log_msg(f"      🌟🚀 [GOLDEN-OB-TRIGGER] Tự kích hoạt OrderBlock ({_gmd.upper()}) từ vùng {_gm['pattern_id']}", "trade")

            # Mở khóa FLOW-LIVE (is_live=True, strength >= 0.70) tự đưa ra tín hiệu độc lập
            try:
                _fl_sig = scan_context.get('_v5_flow_signal') if isinstance(scan_context, dict) else None
                if (
                    FLOW_AUTO_TRADE_ENABLED
                    and isinstance(_fl_sig, dict)
                    and bool(_fl_sig.get('is_live', False))
                    and float(_fl_sig.get('strength', 0.0) or 0.0) >= FLOW_AUTO_TRADE_MIN_STRENGTH
                ):
                    _fl_dir = normalize_direction(_fl_sig.get('direction'))
                    _fl_pid = str(_fl_sig.get('pattern_id', 'FLOW_OB'))
                    if _fl_pid.upper().startswith(("LIQ_", "OB_BULL_")):
                        _fl_dir = None  # Khóa LIQ_HIGH/LIQ_LOW (WR 37-40% hôm nay) không tự bắn lệnh độc lập
                    _fl_mapped = 'FVG_Pullback' if 'FVG' in _fl_pid.upper() else ('LiquiditySweep' if 'LIQ' in _fl_pid.upper() else 'OrderBlock')
                    if _fl_dir in ('call', 'put') and not any(s[0] == _fl_mapped and s[1] == _fl_dir for s in all_signals):
                        all_signals.append((_fl_mapped, _fl_dir, 'PA'))
                        if float(_fl_sig.get('strength', 0.0) or 0.0) >= 0.85:
                            scan_context['_flow_live_solo_boost'] = _fl_dir
                            all_signals.append(('BreakRetest', _fl_dir, 'PA'))
                        log_msg(
                            f"      🌊🚀 [FLOW-LIVE-TRIGGER] {_fl_pid} (str={float(_fl_sig.get('strength', 0)):.2f}) "
                            f"tự kích hoạt tín hiệu độc lập -> {_fl_mapped} ({_fl_dir.upper()})",
                            "trade",
                        )
            except Exception as _flt_err:
                logging.warning(f"[FLOW-LIVE-TRIGGER] error: {_flt_err}")

            if not all_signals and globals().get("PRO_FAST_MODE", False) and _ai_meta_labeler is not None and _ai_meta_labeler.is_ready():
                _c_o, _c_c = float(last['open']), float(last['close'])
                _c_h, _c_l = float(last['high']), float(last['low'])
                _c_rng = max(_c_h - _c_l, 1e-9)
                _cand_dir = 'call' if _c_c > _c_o else ('put' if _c_c < _c_o else None)
                _is_strong_tf_dir = (
                    (regime == "STRONG_TREND_UP" and _cand_dir == "call")
                    or (regime == "STRONG_TREND_DOWN" and _cand_dir == "put")
                )
                _min_push_alpha = 0.05 if _is_strong_tf_dir else 0.12
                if _cand_dir is not None and abs(_c_c - _c_o) / _c_rng >= 0.45:
                    _t8 = tick_tracker.analyze_last_closed_candle(_cand_dir, window_sec=8.0)
                    if _t8.get("available") and _t8.get("aligned_push_pips", 0.0) >= _min_push_alpha and not _t8.get("is_fading"):
                        _alpha_feats = {
                            "atr_pips": float(atr_params['atr_raw'] / PIP_SIZE),
                            "body_ratio": abs(_c_c - _c_o) / _c_rng,
                            "wick_ratio": ((min(_c_o, _c_c) - _c_l) if _cand_dir == 'call' else (_c_h - max(_c_o, _c_c))) / _c_rng,
                            "dist_to_zone_pips": 1.5,
                            "rr_pips": 2.2,
                            "rsi": 55.0 if _cand_dir == 'call' else 45.0,
                            "ma_dist_atr": 0.4 if _cand_dir == 'call' else -0.4,
                            "m5_atr_norm": float(m5_strength),
                            "m15_atr_norm": float(m15_strength),
                            "tick_push_8s": float(_t8.get("aligned_push_pips", 0.0)),
                        }
                        _alpha_prob = _ai_meta_labeler.predict_win_prob(_cand_dir, _alpha_feats)
                        _disc_ok, _disc_w, _ = evaluate_discovery_edge(scan_context, _cand_dir)
                        _ai_thr_a = 0.51 if (_disc_ok and _disc_w >= 0.62) else 0.54
                        _mp_thr_a = 0.51 if (_disc_ok and _disc_w >= 0.62) else 0.54
                        if _alpha_prob is not None and _alpha_prob >= _ai_thr_a:
                            if '_mp_brain' in globals() and _mp_brain is not None:
                                _mp_alpha = _mp_brain.query(df['close'].values[-60:], _cand_dir)
                                if _mp_alpha.get('ready') and float(_mp_alpha.get('win_prob', 0.0)) >= _mp_thr_a and _t8.get('aligned_push_pips', 0.0) >= (0.05 if _is_strong_tf_dir else 0.18):
                                    all_signals.append(('AI_Alpha', _cand_dir, 'PA'))
                                    _d_tag = f", Disc={_disc_w:.0%}" if _disc_ok else ""
                                    log_msg(f"      🚀 [AI+MP-ALPHA] Kích hoạt tín hiệu {_cand_dir.upper()} (AI={_alpha_prob:.1%}, MP={float(_mp_alpha['win_prob']):.1%}{_d_tag}, push={_t8['aligned_push_pips']:+.2f}p)", "trade")

            _micro_res = _analyze_microstructure_orderflow(df, tick_tracker, PIP_SIZE)
            if _micro_res.get("ready"):
                scan_context["_micro_z_score"] = float(_micro_res.get("z_score", 0.0) or 0.0)
                log_msg(
                    f"      🔬 [MICRO-VWAP] px={float(last['close']):.5f} vwap={_micro_res['vwap']:.5f} "
                    f"(Z={_micro_res['z_score']:+.2f}σ) | UpTick={_micro_res['up_ratio']:.0%} Delta={_micro_res['delta_imb']:+.0%}",
                    "trade",
                )
            if _micro_res.get("signal") in ("call", "put"):
                _ms_dir = _micro_res["signal"]
                _ms_pat = _micro_res["pattern"]
                if not any(s[0] == _ms_pat and s[1] == _ms_dir for s in all_signals):
                    all_signals.append((_ms_pat, _ms_dir, "PA"))
                    log_msg(f"      ⚡🧬 [MICRO-ORDERFLOW] {_micro_res['reason']}", "trade")

            # Tự kích hoạt tín hiệu khi nến đúc Cản Tương Lai Z45 / Z75 mới
            _e20_pre = float(df["close"].ewm(span=20, adjust=False).mean().iloc[-1])
            for _cand_z in ("call", "put"):
                _z_ok, _z_tp, _z_ms = _evaluate_mid_channel_blindspots(
                    price=float(last["close"]),
                    action=_cand_z,
                    zone_mgr_obj=zone_mgr,
                    ema20_val=_e20_pre,
                    tick_info_obj=_early_tick_8s if isinstance(_early_tick_8s, dict) else None,
                    micro_res_obj=_micro_res if isinstance(_micro_res, dict) else None,
                    has_break_retest=bool(br_signal),
                    pip_size=PIP_SIZE,
                )
                if _z_ok and _z_tp in ("Z45_BOUNCE", "Z75_BOUNCE") and not any(s[1] == _cand_z for s in all_signals):
                    all_signals.append(("OrderBlock", _cand_z, "PA"))
                    log_msg(f"      🌟🧭 [{_z_tp}-TRIGGER] Tự kích hoạt tín hiệu từ cản tương lai → {_cand_z.upper()}", "trade")

            if not all_signals and globals().get("HIGH_FREQ_M1_MODE", False):
                _hf_o, _hf_c = float(last['open']), float(last['close'])
                _hf_body_p = abs(_hf_c - _hf_o) / PIP_SIZE
                if _hf_body_p >= 0.20:
                    _hf_dir = 'call' if _hf_c > _hf_o else 'put'
                    all_signals.append(('M1_Candle_Flow', _hf_dir, 'PA'))
                    log_msg(f"      ⚡🌊 [HFC-M1] Kích hoạt luồng nến M1 ({_hf_dir.upper()}, body={_hf_body_p:.2f}p)", "trade")

            if not all_signals:
                _emit_gate_event(
                    scan_context,
                    "SIGNAL_DETECTION",
                    "skip",
                    "no directional signals found",
                )
                log_msg("      No signals found")
                wait_until_next_minute(dashboard)
                continue

            voting_signals = [s for s in all_signals if s[0] not in NO_VOTE_PATTERNS]
            neutral_names = [s[0] for s in all_signals if s[0] in NO_VOTE_PATTERNS]

            if not voting_signals:
                reason = (
                    f"Only neutral pattern(s): {', '.join(neutral_names)}; "
                    "no directional vote"
                )
                _emit_gate_event(
                    scan_context,
                    "SIGNAL_DETECTION",
                    "skip",
                    reason,
                    patterns=neutral_names,
                )
                log_msg(f"      ⛔ [NO-VOTE] {reason} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=reason)
                continue

            _emit_gate_event(
                scan_context,
                "SIGNAL_DETECTION",
                "pass",
                f"{len(voting_signals)} directional vote(s) available",
                patterns=[signal[0] for signal in voting_signals],
            )
            calls = [s for s in voting_signals if s[1] == 'call']
            puts = [s for s in voting_signals if s[1] == 'put']
            swing_retest_action = _get_swing_retest_action(
                market_structure, structure_m5_trend
            )

            _atr_for_quality = atr_params['atr_raw']

            def _weight(sigs):
                if _knowledge_brain is None or not (ENABLE_KNOWLEDGE_BRAIN and _knowledge_brain.is_ready()):
                    weighted_signals = [
                        (signal, 2 if signal[0] in STRONG_REVERSAL_PATTERNS else 1)
                        for signal in sigs
                    ]
                    if ENABLE_PA_CORRELATION_FILTER:
                        return _sum_independent_vote_weights(weighted_signals)
                    return sum(weight for _signal, weight in weighted_signals)

                pa_names_side = [s[0] for s in sigs if s[2] == 'PA' and s[0] != 'BreakRetest']
                if ENABLE_PA_CORRELATION_FILTER:
                    pa_eff_side = _count_independent_pa(pa_names_side)
                else:
                    pa_eff_side = len(pa_names_side)

                kb_ctx_side = {
                    'session': session,
                    'regime': regime,
                    'zone_stars': zone_stars_early,
                    'zone_is_edge': zone_is_edge_early,
                    'trend_m5': trend,
                    'trend_m15': t15,
                    'sideways': sideways,
                    'sideways_m15': s15,
                    'vol_ratio': _vol_ratio,
                    'pa_count': pa_eff_side,
                }

                weighted_signals = []
                for s in sigs:
                    base_w = 2 if s[0] in STRONG_REVERSAL_PATTERNS else 1
                    try:
                        q, kb_fallback, kb_error = _knowledge_brain.score_with_status(
                            s[0], s[1], kb_ctx_side, source="live"
                        )
                        if kb_fallback:
                            _emit_gate_event(
                                scan_context,
                                "KB_VOTE_WEIGHT",
                                "fallback_bypass",
                                f"{s[0]} scoring fallback: {kb_error}",
                                fallback=True,
                                evaluated=False,
                                pattern=s[0],
                            )
                        mult = _knowledge_brain.weight_multiplier(q)
                        weighted_w = base_w * mult
                        weighted_signals.append((s, weighted_w))
                        if KNOWLEDGE_BRAIN_VERBOSE:
                            log_msg(
                                f"      🧠 {s[0]} {s[1].upper()}: q={q:.3f} "
                                f"mult={mult:.2f} → w={weighted_w:.2f} (base={base_w})",
                                "trade")
                    except Exception as e:
                        logging.warning(f"KB weight {s[0]}: {e}")
                        _emit_gate_event(
                            scan_context,
                            "KB_VOTE_WEIGHT",
                            "fallback_bypass",
                            f"{s[0]}: {type(e).__name__}: {e}",
                            fallback=True,
                            evaluated=False,
                            pattern=s[0],
                        )
                        weighted_signals.append((s, base_w))
                if ENABLE_PA_CORRELATION_FILTER:
                    return _sum_independent_vote_weights(weighted_signals)
                return sum(weight for _signal, weight in weighted_signals)

            if calls and puts and ENABLE_WEIGHTED_CONFLICT:
                with _phase("kb_score"):
                    score_call = _weight(calls)
                    score_put = _weight(puts)
                diff = abs(score_call - score_put)
                if diff < CONFLICT_DIFF_MIN:
                    _radar_tiebreak = (
                        scan_context.get('_radar_fav_dir')
                        if isinstance(scan_context, dict)
                        and scan_context.get('_radar_stance') in ('THUAN_SONG_CALL', 'THUAN_SONG_PUT', 'DAO_CHIEU_BIEN')
                        else None
                    )
                    _tie_winner = swing_retest_action or _radar_tiebreak
                    if _tie_winner is None:
                        _emit_gate_event(
                            scan_context,
                            "CONFLICT_RESOLUTION",
                            "skip",
                            f"balanced votes: call={score_call:.2f}, "
                            f"put={score_put:.2f}, diff={diff:.2f}",
                        )
                        log_msg(f"      ⚠️ CONFLICT: call={score_call:.2f} vs put={score_put:.2f} "
                                f"(diff={diff:.2f} < {CONFLICT_DIFF_MIN}) -> skip")
                        wait_until_next_minute(dashboard)
                        continue
                    consensus_action = _tie_winner
                    _emit_gate_event(
                        scan_context,
                        "CONFLICT_RESOLUTION",
                        "pass",
                        f"balanced votes resolved by M1 swing retest to "
                        f"{consensus_action.upper()}",
                    )
                    log_msg(
                        f"      ✅ [SWING-RETEST-CONFLICT] balanced votes resolved "
                        f"by M1/Radar tie-breaker to {consensus_action.upper()}"
                    )
                else:
                    consensus_action = 'call' if score_call > score_put else 'put'
                    _emit_gate_event(
                        scan_context,
                        "CONFLICT_RESOLUTION",
                        "pass",
                        f"weighted votes resolved to {consensus_action.upper()}: "
                        f"call={score_call:.2f}, put={score_put:.2f}",
                    )
                    log_msg(f"      🔀 CONFLICT RESOLVED: call={score_call:.2f} vs put={score_put:.2f} "
                            f"-> {consensus_action.upper()}")
                agreeing = calls if consensus_action == 'call' else puts
            elif calls and puts:
                if swing_retest_action is None:
                    _emit_gate_event(
                        scan_context,
                        "CONFLICT_RESOLUTION",
                        "skip",
                        "strict directional conflict without swing-retet resolution",
                    )
                    log_msg(f"      CONFLICT (strict): skip")
                    wait_until_next_minute(dashboard)
                    continue
                consensus_action = swing_retest_action
                agreeing = calls if consensus_action == 'call' else puts
                _emit_gate_event(
                    scan_context,
                    "CONFLICT_RESOLUTION",
                    "pass",
                    f"strict conflict resolved by M1 swing retest to "
                    f"{consensus_action.upper()}",
                )
                log_msg(
                    f"      ✅ [SWING-RETEST-CONFLICT] conflict resolved by "
                    f"M1 {consensus_action.upper()} BOS retest"
                )
            else:
                consensus_action = 'call' if calls else 'put'
                agreeing = calls if calls else puts
                _emit_gate_event(
                    scan_context,
                    "CONFLICT_RESOLUTION",
                    "pass",
                    "only one directional side has votes",
                )

            dashboard.update(
                current_signal=consensus_action.upper(),
                current_signal_reason=(
                    f"{consensus_action.upper()} candidate detected; evaluating filters."
                ),
                last_signal=consensus_action.upper(),
            )
            agreeing_names = [s[0] for s in agreeing]

            # v9.4.1: Tweezer-ALONE strict guard
            _has_tl_support = isinstance(scan_context.get('_tl_info'), dict) and scan_context['_tl_info'].get('signal') == consensus_action
            _has_tick_support = isinstance(_early_tick_8s, dict) and float(_early_tick_8s.get('aligned_push_pips', 0.0) or 0.0) >= 0.45
            if _TWEEZER_STRICT_OK and len(set(agreeing_names)) == 1 and 'Tweezer' in agreeing_names and not _has_tl_support and not _has_tick_support and zone_stars_early == 0:
                _tw_strict = pattern_tweezer_with_trend(df)
                _tw_expected = 1 if consensus_action == 'call' else -1
                if _tw_strict != _tw_expected:
                    if globals().get("HIGH_FREQ_M1_MODE", False) and abs(float(last["close"]) - float(last["open"])) >= 0.20 * PIP_SIZE:
                        agreeing_names = ["M1_Candle_Flow"]
                        agreeing = [("M1_Candle_Flow", consensus_action, "PA")]
                        log_msg(f"      ⚡🌊 [HFC-M1-FALLBACK] Chuyển Tweezer đơn lẻ sang M1_Candle_Flow ({consensus_action.upper()})", "trade")
                    else:
                        log_msg(f"      ⛔ [TWEEZER-STRICT] alone + không đạt pos/EMA → skip", "warning")
                        wait_until_next_minute(dashboard)
                        continue
            # v8.12: TICK REJECTION FILTER — block reversal signal ngược tick mạnh
            scan_context["direction"] = consensus_action.upper()
            scan_context["patterns"] = agreeing_names
            scan_context["pattern"] = agreeing_names[0] if agreeing_names else None
            is_369_present = any(s[2] == '369' for s in agreeing)
            has_mau_M = any(s[0] == 'Mau-M' for s in agreeing)
            has_br = any(s[0] == 'BreakRetest' for s in agreeing)

            learning_filter_debug = {
                'enabled': ENABLE_LEARNING_FILTERS,
                'data_status': learning_filter_data_status,
                'status': 'disabled' if not ENABLE_LEARNING_FILTERS else 'unavailable',
                'matched_patterns': [],
            }
            if has_br:
                learning_filter_debug['status'] = 'break_retest_bypass'
                _emit_gate_event(
                    scan_context,
                    "LEARNING_FILTER",
                    "pass",
                    "valid BreakRetest bypass",
                    evaluated=False,
                )
            elif ENABLE_LEARNING_FILTERS and learning_filter_data_status == "active":
                blocked_patterns = [
                    {
                        'pattern': name,
                        **learning_blacklist[name],
                    }
                    for name in agreeing_names
                    if name in learning_blacklist
                ]
                learning_filter_debug['matched_patterns'] = blocked_patterns
                if blocked_patterns:
                    _emit_gate_event(
                        scan_context,
                        "LEARNING_FILTER",
                        "block",
                        ", ".join(item["pattern"] for item in blocked_patterns),
                    )
                    learning_filter_debug['status'] = 'blocked'
                    reason = ", ".join(
                        f"{item['pattern']} (n={item['n']}, "
                        f"WR={item['wr']:.1%})"
                        for item in blocked_patterns
                    )
                    log_msg(
                        f"      ⛔ [LEARNING-FILTER] {reason} → skip",
                        "warning",
                    )
                    _emit_trade_debug_event(
                        "learning_filter_block",
                        scan_context,
                        asset=TRADING_ASSET,
                        timeframe_seconds=CANDLE_TIME,
                        action=consensus_action,
                        agreed_patterns=agreeing_names,
                        learning_filter=learning_filter_debug,
                    )
                    wait_until_next_minute(dashboard)
                    continue
                learning_filter_debug['status'] = 'pass'
                _emit_gate_event(
                    scan_context,
                    "LEARNING_FILTER",
                    "pass",
                    "no learning blacklist match",
                )
            elif ENABLE_LEARNING_FILTERS:
                _emit_gate_event(
                    scan_context,
                    "LEARNING_FILTER",
                    "fallback_bypass",
                    f"learning report {learning_filter_data_status}; filter unavailable",
                    fallback=True,
                    evaluated=False,
                )
            else:
                _emit_gate_event(
                    scan_context,
                    "LEARNING_FILTER",
                    "pass",
                    "learning filter disabled",
                    evaluated=False,
                )

            pa_patterns_in_agree = [s[0] for s in agreeing
                                     if s[2] == 'PA' and s[0] != 'BreakRetest']
            if ENABLE_PA_CORRELATION_FILTER:
                pa_effective_count = _count_independent_pa(pa_patterns_in_agree)
                if pa_effective_count != len(pa_patterns_in_agree):
                    log_msg(
                        f"      🔗 PA correlation: {len(pa_patterns_in_agree)} detectors "
                        f"→ {pa_effective_count} independent",
                        "trade")
            else:
                pa_effective_count = len(pa_patterns_in_agree)
            # v8.16 AUDIT-2 (NO BEHAVIOR CHANGE): log PA group concordance
            try:
                _a2_concord = []
                for _gidx, _grp in enumerate(PA_CORRELATION_GROUPS):
                    _cnt = sum(1 for _p in pa_patterns_in_agree if _p in _grp)
                    if _cnt >= 2:
                        _a2_concord.append((_gidx, _cnt, list(_grp)[:3]))
                if _a2_concord:
                    log_msg(
                        f"      🔬 [PA-CONCORD-AUDIT] {len(_a2_concord)} group multi-agree "
                        f"→ pa_eff={pa_effective_count} (would_bonus={pa_effective_count+1}) "
                        f"groups={_a2_concord}",
                        "trade",
                    )
            except Exception as _a2e:
                log_msg(f"      ⚠️ [PA-CONCORD-AUDIT] error: {_a2e}", "warning")
            # v8.7.R3.3: Block Star+MornStar alone (0/2 historical win rate)
            _ema20_g = float(df['close'].ewm(span=20, adjust=False).mean().iloc[-1])
            _ema50_g = float(df['close'].ewm(span=50, adjust=False).mean().iloc[-1])
            _px_g = float(last['close'])
            _opposes_both_ema = (
                (consensus_action == 'call' and _px_g < _ema20_g < _ema50_g)
                or (consensus_action == 'put' and _px_g > _ema20_g > _ema50_g)
            )
            if set(pa_patterns_in_agree) <= {'Star', 'MornStar', 'ThreeMethods'} and {'Star', 'MornStar'}.issubset(set(pa_patterns_in_agree)) and _opposes_both_ema and not m1_at_early:
                log_msg("      ⛔ [EMA-REVERSAL-GUARD] Star+MornStar ngược cả EMA20 & EMA50 khi M1 chưa chạm cản → skip", "warning")
                wait_until_next_minute(dashboard)
                continue
            if set(pa_patterns_in_agree) == {'Star', 'MornStar'}:
                _emit_gate_event(
                    scan_context,
                    "PA_SUFFICIENCY",
                    "block",
                    "Star+MornStar alone (0/2 historical win rate) requires 3rd pattern",
                )
                log_msg(
                    "      ⛔ [PA-SUFFICIENCY] Star+MornStar alone — 0% win rate → skip",
                    "warning"
                )
                wait_until_next_minute(dashboard)
                continue

            m1_at = m1_at_early
            m5_at = m5_at_early
            minor_zone_bias_soft_pass = None
            minor_zone_entry_soft_passes = []
            minor_zone_soft_pass_reasons = []

            # [v9.3.4] M1-STRONG-OVERRIDE cho ZONE-ENTRY
            # Khi M1 đã có BOS/RETEST cùng chiều signal + trend rõ ràng
            # → override M5/M15 zone bias (lag ~100 phút)
            _m1_strong_override_zone = False
            try:
                _m1s = (market_structure or {}).get("M1", {})
                _m1s_event = str(_m1s.get("structure_event", "")).upper()
                _m1s_struct = str(_m1s.get("structure", "")).upper()

                # (a) M1 BOS/RETEST cùng chiều signal
                _m1s_bos_agrees = (
                    (consensus_action == "put" and ("BEARISH_BOS" in _m1s_event or "BEARISH_BREAK" in _m1s_event)) or
                    (consensus_action == "call" and ("BULLISH_BOS" in _m1s_event or "BULLISH_BREAK" in _m1s_event))
                )

                # (b) M1 trend structure mạnh cùng chiều
                _m1s_trend_agrees = (
                    (consensus_action == "put" and "DOWNTREND" in _m1s_struct) or
                    (consensus_action == "call" and "UPTREND" in _m1s_struct)
                )

                # (c) EMA gap > 1.5 ATR — momentum thực sự (tính trực tiếp từ df & atr_params)
                _m1s_ema_strong = False
                try:
                    _ema20_m1s = float(df["close"].ewm(span=20, adjust=False).mean().iloc[-1])
                    _atr_raw_m1s = max(float(atr_params.get("atr_raw") or 0.0), 1e-9)
                    _m1s_maD = (float(last["close"]) - _ema20_m1s) / _atr_raw_m1s
                    _m1s_ema_strong = (
                        (consensus_action == "put" and _m1s_maD <= -1.5) or
                        (consensus_action == "call" and _m1s_maD >= 1.5)
                    )
                except Exception:
                    pass

                # Trigger: (BOS cùng chiều) HOẶC (trend + EMA mạnh)
                _m1_strong_override_zone = _m1s_bos_agrees or (_m1s_trend_agrees and _m1s_ema_strong)

                if _m1_strong_override_zone:
                    log_msg(
                        f"      🟢 [M1-ZONE-OVERRIDE] M1 mạnh cùng chiều {consensus_action.upper()} "
                        f"(bos={_m1s_bos_agrees}, trend={_m1s_trend_agrees}, ema={_m1s_ema_strong}) "
                        f"→ bypass M5/M15 zone bias",
                        "trade",
                    )
            except Exception as _m1s_err:
                log_msg(f"      ⚠️ [M1-ZONE-OVERRIDE] error: {_m1s_err}", "warning")


            # [CHỐT AN TOÀN ROLE-REVERSAL]: Cấm đánh xuyên trần/sàn vừa bị phá vỡ
            _rr_open = float(last['open'])
            _rr_state = str(zone.get('state', 'IDLE')) if isinstance(zone, dict) else 'IDLE'
            _rr_level = float((zone.get('breakout_value') or zone.get('level') or zone.get('nearest') or 0.0)) if isinstance(zone, dict) else 0.0
            if consensus_action == 'call' and _rr_state == 'WAIT_RETEST_DOWN' and _rr_level > 0 and _rr_open < _rr_level:
                _emit_gate_event(
                    scan_context,
                    "ZONE_BIAS",
                    "block",
                    f"Role-reversal: CALL below broken support {_rr_level:.5f} (open={_rr_open:.5f})",
                )
                log_msg(
                    f"      ⛔ [ROLE-REVERSAL] Giá mở ({_rr_open:.5f}) dưới cản vừa thủng {_rr_level:.5f} → chặn CALL",
                    "warning",
                )
                wait_until_next_minute(dashboard)
                continue
            if consensus_action == 'put' and _rr_state == 'WAIT_RETEST_UP' and _rr_level > 0 and _rr_open > _rr_level:
                _emit_gate_event(
                    scan_context,
                    "ZONE_BIAS",
                    "block",
                    f"Role-reversal: PUT above broken resistance {_rr_level:.5f} (open={_rr_open:.5f})",
                )
                log_msg(
                    f"      ⛔ [ROLE-REVERSAL] Giá mở ({_rr_open:.5f}) trên cản vừa phá {_rr_level:.5f} → chặn PUT",
                    "warning",
                )
                wait_until_next_minute(dashboard)
                continue

            if zone['bias'] and zone_is_edge_early:
                z_action = 'call' if zone['bias'] == 'CALL' else 'put'
                if z_action == consensus_action:
                    _emit_gate_event(
                        scan_context,
                        "ZONE_BIAS",
                        "pass",
                        f"{zone['bias']} bias agrees with signal",
                    )
                    log_msg(f"      Zone bias ({zone['bias']}) + signals")
                    m1_at = True
                else:
                    zone_event = zone.get('zone_event') or {}
                    event_type = str(zone_event.get('type', '')).lower()
                    bias_zone_label = zone.get('bias_zone_label')
                    event_zone_label = zone_event.get('zone_label')
                    confirmed_override = (
                        event_type in {'retest', 'false_breakout'}
                        and bool(bias_zone_label)
                        and str(event_zone_label or '').strip().lower()
                        == str(bias_zone_label).strip().lower()
                        and is_counter_edge_breakout_confirmed(
                            bias_zone_label,
                            consensus_action,
                            zone.get('state'),
                            zone.get('reason'),
                            zone_value=zone_event.get('zone_value'),
                            previous_close=float(prev['close']),
                            candle_high=float(last['high']),
                            candle_low=float(last['low']),
                            candle_close=float(last['close']),
                            tolerance=zone_mgr.tolerance_minor,
                            breakout_margin=zone_mgr.U * 0.1,
                            event=zone_event,
                            active_breakout_label=zone.get('breakout_label'),
                            active_breakout_direction=zone.get('breakout_direction'),
                            active_breakout_value=zone.get('breakout_value'),
                        )
                    )
                    if confirmed_override:
                        _emit_gate_event(
                            scan_context,
                            "ZONE_BIAS",
                            "pass",
                            f"matching confirmed M1 {event_type} permits "
                            f"{consensus_action.upper()} against {zone['bias']} bias",
                        )
                        log_msg(
                            f"      ✅ [ZONE-BIAS-OVERRIDE] {event_type} "
                            f"{consensus_action.upper()} confirms "
                            f"{zone['bias']} zone {bias_zone_label}",
                            "trade",
                        )
                        m1_at = True
                    else:
                        _z_reason_up = str(zone.get('reason') or '').upper()
                        _opposing_retest_active = (
                            (consensus_action == 'call' and 'RETEST_DOWN_OK' in _z_reason_up)
                            or (consensus_action == 'put' and 'RETEST_UP_OK' in _z_reason_up)
                        )
                        can_defer_minor_zone_bias = (
                            ENABLE_MINOR_ZONE_TREND_OVERRIDE
                            and not _opposing_retest_active
                            and has_minor_zone_trend_alignment(
                                bias_zone_label,
                                consensus_action,
                                regime,
                                t15,
                                s15,
                            )
                        )
                        _zb_tick_push = float(_early_tick_8s.get('aligned_push_pips', 0.0) or 0.0) if isinstance(_early_tick_8s, dict) and _early_tick_8s.get('available') else 0.0
                        _zb_tick_rej = float(_early_tick_8s.get('close_rejection_pips', 0.0) or 0.0) if isinstance(_early_tick_8s, dict) and _early_tick_8s.get('available') else 0.0
                        if can_defer_minor_zone_bias or (_zb_tick_push >= 0.25 and _zb_tick_rej <= 0.05):
                            minor_zone_bias_soft_pass = (
                                f"M1 {bias_zone_label} opposes "
                                f"{consensus_action.upper()}"
                            )
                        else:
                            _emit_gate_event(
                                scan_context,
                                "ZONE_BIAS",
                                "block",
                                f"{zone['bias']} opposes {consensus_action.upper()} "
                                "without matching confirmed M1 event",
                            )
                            log_msg(
                                f"      ⛔ [ZONE-BIAS-OVERRIDE] {zone['bias']} "
                                f"opposes {consensus_action.upper()} without a "
                                "matching, confirmed M1 retest/false-breakout → skip",
                                "warning",
                            )
                            wait_until_next_minute(dashboard)
                            continue
            elif zone['bias'] and not zone_is_edge_early:
                _emit_gate_event(
                    scan_context,
                    "ZONE_BIAS",
                    "pass",
                    "middle-zone bias is informational only",
                    evaluated=False,
                )
                log_msg(
                    f"      Zone bias ({zone['bias']}) IGNORED — middle zone (v8.2)",
                    "trade"
                )
            else:
                _emit_gate_event(
                    scan_context,
                    "ZONE_BIAS",
                    "pass",
                    "no edge-zone directional bias to evaluate",
                    evaluated=False,
                )

            _m5_state_norm = _normalize_m5_zone_states(zone_m5)
            _m5_zreason = _m5_state_norm['reason']
            _m1_struct = market_structure.get('M1') if isinstance(market_structure, dict) else {}
            _m1_bos_dir = _m1_struct.get('bos', 'NONE') if isinstance(_m1_struct, dict) else 'NONE'
            _m5_closed_agrees = (
                isinstance(scan_context, dict)
                and (
                    scan_context.get('_pending_box_breakout') == consensus_action
                )
            )
            _m1_invalidated_m5_up = (_m1_bos_dir == 'BEARISH_BOS') or (consensus_action == 'put' and _m5_closed_agrees)
            _m1_invalidated_m5_dn = (_m1_bos_dir == 'BULLISH_BOS') or (consensus_action == 'call' and _m5_closed_agrees)
            _tick_golden_m5_unlock = (
                isinstance(_early_tick_8s, dict)
                and _early_tick_8s.get('available')
                and float(_early_tick_8s.get('aligned_push_pips', 0.0) or 0.0) >= 0.35
                and float(_early_tick_8s.get('velocity_ratio', 0.0) or 0.0) >= 0.85
                and float(_early_tick_8s.get('close_rejection_pips', 0.0) or 0.0) <= 0.05
            )
            _radar_edge_bounce_ok = (
                (
                    isinstance(scan_context, dict)
                    and scan_context.get('_radar_stance') == "DAO_CHIEU_BIEN"
                    and scan_context.get('_radar_fav_dir') == consensus_action
                    and isinstance(_early_tick_8s, dict)
                    and float(_early_tick_8s.get('aligned_push_pips', 0.0) or 0.0) >= 0.25
                )
                or _tick_golden_m5_unlock
            )
            if consensus_action == 'put' and ('BREAKOUT UP' in _m5_zreason or 'RETEST_UP_OK' in _m5_zreason) and not _m1_invalidated_m5_up and not _radar_edge_bounce_ok and not ((zone_stars_early >= 1 and pa_effective_count >= 2) or setup_stars >= 4 or globals().get('HIGH_FREQ_M1_MODE', False) or bool(set(agreeing_names) & {'Micro_Flow', 'VWAP_MeanRev', 'Tick_Absorption', 'M1_Candle_Flow'})):
                # v8.17 M5CT-AUDIT (LOG-ONLY): would bypass apply?
                try:
                    _m5ct_pa = locals().get("pa_patterns_in_agree") or []
                    _REV_D = ("MornStar","EveStar","MorningStar","EveningStar","Star","Engulfing","Piercing","Harami","HangingMan","ShootingStar","3BarExhaustion","DarkCloud")
                    _m5ct_rev_cnt = sum(1 for _p in _m5ct_pa if str(_p) in _REV_D)
                    _m5ct_m15 = None
                    try: _m5ct_m15 = _a_m15
                    except NameError: pass
                    _m5ct_would = (_m5ct_rev_cnt >= 2)
                    if _m5ct_would:
                        log_msg(f"      🔬 [M5CT-AUDIT] rev_pa={_m5ct_rev_cnt} m15={_m5ct_m15} → WOULD_OVERRIDE=True", "trade")
                except Exception:
                    pass
                log_msg(f"      ⛔ [M5-RETEST-CONFLICT][P0-3] M5 đang {_m5_zreason} → chặn PUT", "warning")
                wait_until_next_minute(dashboard)
                continue
            if consensus_action == 'call' and ('BREAKOUT DOWN' in _m5_zreason or 'RETEST_DOWN_OK' in _m5_zreason) and not _m1_invalidated_m5_dn and not _radar_edge_bounce_ok and not ((zone_stars_early >= 1 and pa_effective_count >= 2) or setup_stars >= 4 or globals().get('HIGH_FREQ_M1_MODE', False) or bool(set(agreeing_names) & {'Micro_Flow', 'VWAP_MeanRev', 'Tick_Absorption', 'M1_Candle_Flow'})):
                log_msg(f"      ⛔ [M5-RETEST-CONFLICT][P0-3] M5 đang {_m5_zreason} → chặn CALL", "warning")
                wait_until_next_minute(dashboard)
                continue
            elif _radar_edge_bounce_ok and ('BREAKOUT DOWN' in _m5_zreason or 'RETEST_DOWN_OK' in _m5_zreason):
                log_msg(f"      🔭 [RADAR-BOUNCE-UNLOCK] Radar [DAO_CHIEU_BIEN] + Tick đẩy mạnh (+{_early_tick_8s.get('aligned_push_pips', 0):.2f}p) → mở khóa bắt hồi CALL", "trade")

            if ENABLE_MTF_ZONE_ENTRY_FILTER:
                # v8.7.R8: bỏ M1 khỏi zone entry filter — quá noisy.
                # M1 zone đã có zone_bias_override + zone_stars scoring xử lý riêng.
                zone_timeframes = [
                    ('M5', zone_mgr_m5, zone_m5, df_m5_closed),
                ]
                if ENABLE_M15_ZONE_SYSTEM and zone_m15 and df_m15_closed is not None:
                    zone_timeframes.append(
                        ('M15', zone_mgr_m15, zone_m15, df_m15_closed)
                    )
                zone_block_reason = None
                for timeframe, manager, timeframe_zone, timeframe_df in zone_timeframes:
                    if timeframe_df is None or len(timeframe_df) < 2:
                        continue
                    current = timeframe_df.iloc[-1]
                    previous = timeframe_df.iloc[-2]
                    for label, _zone_type, level in timeframe_zone.get('touched_zones', []):
                        preferred_direction = get_zone_direction(label)
                        if preferred_direction == 'both' or preferred_direction == consensus_action:
                            continue
                        if is_counter_edge_breakout_confirmed(
                            label,
                            consensus_action,
                            timeframe_zone.get('state'),
                            timeframe_zone.get('reason'),
                            zone_value=float(level),
                            previous_close=float(previous['close']),
                            candle_high=float(current['high']),
                            candle_low=float(current['low']),
                            candle_close=float(current['close']),
                            tolerance=(
                                manager.tolerance_major
                                if timeframe == 'M15'
                                else manager.tolerance_minor
                            ),
                            breakout_margin=manager.U * 0.1,
                            event=timeframe_zone.get('zone_event'),
                            active_breakout_label=timeframe_zone.get('breakout_label'),
                            active_breakout_direction=timeframe_zone.get('breakout_direction'),
                            active_breakout_value=timeframe_zone.get('breakout_value'),
                        ):
                            log_msg(
                                f"      [{timeframe} {label}] counter-direction "
                                f"{consensus_action.upper()} allowed by matching confirmation",
                                "trade",
                            )
                        else:
                            _tf_z_reason_up = str(timeframe_zone.get('reason') or '').upper()
                            _m5_false_brk_flipped = (
                                (consensus_action == 'put' and 'FALSE_BREAKOUT_UP' in _tf_z_reason_up)
                                or (consensus_action == 'call' and 'FALSE_BREAKOUT_DOWN' in _tf_z_reason_up)
                            )
                            _m1_broke_same_level = (
                                str(zone.get('breakout_direction') or '').lower() == consensus_action
                                or (consensus_action == 'put' and 'BREAKOUT DOWN' in str(zone.get('reason') or '').upper())
                                or (consensus_action == 'call' and 'BREAKOUT UP' in str(zone.get('reason') or '').upper())
                                or _m5_false_brk_flipped
                            )
                            _tick_impulse_ze_ok = (
                                isinstance(_early_tick_8s, dict)
                                and _early_tick_8s.get('available')
                                and float(_early_tick_8s.get('aligned_push_pips', 0.0) or 0.0) >= 0.45
                                and float(_early_tick_8s.get('close_rejection_pips', 0.0) or 0.0) <= 0.05
                                and not zone.get('touched_zones')
                            )
                            _radar_edge_rev_ok = (
                                (
                                    isinstance(scan_context, dict)
                                    and scan_context.get('_radar_stance') == "DAO_CHIEU_BIEN"
                                    and scan_context.get('_radar_fav_dir') == consensus_action
                                )
                                or _tick_impulse_ze_ok
                            )
                            can_defer_minor_zone_entry = (
                                (ENABLE_MINOR_ZONE_TREND_OVERRIDE or _m1_broke_same_level or _radar_edge_rev_ok)
                                and timeframe in {'M1', 'M5'}
                                and (
                                    has_minor_zone_trend_alignment(
                                        label,
                                        consensus_action,
                                        regime,
                                        t15,
                                        s15,
                                    )
                                    or _m1_strong_override_zone
                                    or _m1_broke_same_level
                                    or _radar_edge_rev_ok
                                )
                            )
                            if can_defer_minor_zone_entry:
                                minor_zone_entry_soft_passes.append(
                                    f"{timeframe} {label}"
                                )
                            else:
                                zone_block_reason = (
                                    f"{timeframe} {label} prefers "
                                    f"{preferred_direction.upper()}; "
                                    f"{consensus_action.upper()} lacks matching "
                                    f"breakout/retest (m1_override={_m1_strong_override_zone})"
                                )
                        if zone_block_reason and not (globals().get('HIGH_FREQ_M1_MODE', False) or bool(set(agreeing_names) & {'Micro_Flow', 'VWAP_MeanRev', 'Tick_Absorption', 'M1_Candle_Flow'})):
                            break
                if zone_block_reason and not (globals().get('HIGH_FREQ_M1_MODE', False) or bool(set(agreeing_names) & {'Micro_Flow', 'VWAP_MeanRev', 'Tick_Absorption', 'M1_Candle_Flow'})):
                    _emit_gate_event(
                        scan_context,
                        "ZONE_ENTRY",
                        "block",
                        zone_block_reason,
                    )
                    log_msg(f"      ⛔ [ZONE-ENTRY] {zone_block_reason} → skip", "warning")
                    wait_until_next_minute(dashboard)
                    continue

                if not minor_zone_entry_soft_passes:
                    _emit_gate_event(
                        scan_context,
                        "ZONE_ENTRY",
                        "pass",
                        "all touched M1/M5/M15 zones allow the signal direction",
                    )
            else:
                _emit_gate_event(
                    scan_context,
                    "ZONE_ENTRY",
                    "pass",
                    "MTF zone-entry filter disabled",
                    evaluated=False,
                )

            zone_stars = zone_stars_early
            zone_ext_applied = False
            if m1_at_early and not zone_is_edge_early and zone_stars_early == 0:
                _st = str(zone.get('state', '')).upper()
                _is_br = ('WAIT_RETEST' in _st) or ('BREAKOUT' in _st)
                if _is_br:
                    _m5al = ((consensus_action == 'call' and trend == 1) or
                             (consensus_action == 'put' and trend == -1))
                    _m15al = ((consensus_action == 'call' and t15 == 1) or
                              (consensus_action == 'put' and t15 == -1))
                    log_msg(
                        f"      ⚠️ z60 breakout but no +1★ "
                        f"(m5_at={m5_at_early}, m5_aligned={_m5al}, m15_aligned={_m15al})",
                        "trade"
                    )

            near_m1 = zone.get('near_m1_zone', False)
            near_m5 = zone.get('near_m5_zone', False)
            near_zones = zone.get('near_zones', [])
            min_dist_pips = min(
                (abs(float(last['close']) - zval) / PIP_SIZE for _lbl, _t, zval in near_zones),
                default=999.0)

            # Cộng 1* nếu giá tiến sát cản biên (z30/z90 <= 0.5 pip) và đánh đúng chiều bật nảy của cản
            if zone_stars == 0:
                for _lbl, _ltype, _zval in near_zones:
                    _px_b = float(last['close'])
                    _zv_b = float(_zval)
                    _dist_pips = abs(_px_b - _zv_b) / PIP_SIZE
                    # Giá nằm trên cản -> cản là hỗ trợ (ưu tiên CALL); giá nằm dưới cản -> cản là kháng cự (ưu tiên PUT)
                    _preferred = 'call' if _px_b >= _zv_b else 'put'
                    if _is_edge_label(_lbl) and _dist_pips <= 1.0 and _preferred == consensus_action:
                        # v8.15 FIX-1: touched[M5] chỉ là context. Nếu M1 close đã vượt zone
                        # theo hướng trade → zone đã phá, KHÔNG cộng zone-star bounce.
                        _FIX1_zp = None
                        _FIX1_m1c = None
                        _FIX1_pref = str(_preferred).lower() if _preferred is not None else ""
                        try:
                            _FIX1_zobj = None
                            for _vn in ('zone_for_stars', 'zone', 'zone_m1', 'nearest_zone'):
                                _z_candidate = locals().get(_vn)
                                if isinstance(_z_candidate, dict):
                                    _FIX1_zobj = _z_candidate
                                    break
                            if isinstance(_FIX1_zobj, dict):
                                for _k in ('price', 'level', 'zone_price'):
                                    if _k in _FIX1_zobj:
                                        try:
                                            _FIX1_zp = float(_FIX1_zobj[_k])
                                        except Exception:
                                            _FIX1_zp = None
                                        break
                            for _cn in ('candles_m1', 'candles', 'df_m1', 'df'):
                                _c = locals().get(_cn)
                                if _c is None:
                                    continue
                                if hasattr(_c, 'iloc') and len(_c) > 0:
                                    if 'close' in _c.columns:
                                        _FIX1_m1c = float(_c['close'].iloc[-1])
                                    elif 'Close' in _c.columns:
                                        _FIX1_m1c = float(_c['Close'].iloc[-1])
                                elif isinstance(_c, list) and _c and isinstance(_c[-1], dict):
                                    _lc = _c[-1].get('close') or _c[-1].get('Close')
                                    if _lc is not None:
                                        _FIX1_m1c = float(_lc)
                                if _FIX1_m1c is not None:
                                    break
                        except Exception:
                            pass
                        _FIX1_crossed = False
                        if _FIX1_zp is not None and _FIX1_m1c is not None and _FIX1_pref in ('put', 'call'):
                            _FIX1_buff = 0.2 / 10000.0
                            if _FIX1_pref == 'put' and _FIX1_m1c < (_FIX1_zp - _FIX1_buff):
                                _FIX1_crossed = True
                            elif _FIX1_pref == 'call' and _FIX1_m1c > (_FIX1_zp + _FIX1_buff):
                                _FIX1_crossed = True
                        if _FIX1_crossed:
                            log_msg(
                                f"      ⛔ [FIX-1] touched[M5] bị bỏ — M1 close={_FIX1_m1c:.5f} đã vượt "
                                f"zone={_FIX1_zp:.5f} (dir={_FIX1_pref.upper()}) → KHÔNG cộng zone*",
                                "trade",
                            )
                        else:
                            zone_stars = 1
                            log_msg(
                                f"      ✅ [NEAR-EDGE-BOUNCE] Cách {_lbl} {_dist_pips:.2f}p "
                                f"(<= 1.0p) + đúng chiều bật {_preferred.upper()} → +1 zone*",
                            "trade",
                        )
                        break

            elif zone_stars == 0 and NEAR_BOTH_TF_BONUS and near_m1 and near_m5 and zone_is_edge_early:
                zone_stars = 1
                log_msg("      Candle near zones both TF -> +1 zone*")
            elif (zone_stars == 0 and zone_is_edge_early and min_dist_pips <= 2.0):
                zone_stars = 1
                log_msg(
                    f"      🎯 Edge zone within 2.0p ({min_dist_pips:.2f}p) → +1 zone* [ext]",
                    "trade"
                )
            elif zone_stars == 0 and (near_m1 or near_m5):
                log_msg(f"      Candle near zone ({min_dist_pips:.1f} pips, no bonus)")

            zone_bonus = zone_stars >= 1
            setup_stars = 0
            setup_reason = ""


            if has_mau_M:
                trend_ok = ((consensus_action == 'call' and trend == 1) or
                             (consensus_action == 'put' and trend == -1))
                if not trend_ok:
                    non_M = [s for s in agreeing if s[0] != 'Mau-M']
                    if non_M:
                        agreeing = non_M
                        agreeing_names = [s[0] for s in non_M]
                        pa_effective_count = _count_independent_pa(
                            [s[0] for s in non_M if s[2] == 'PA']) if ENABLE_PA_CORRELATION_FILTER \
                            else len([s for s in non_M if s[2] == 'PA'])
                        has_mau_M = False
                        log_msg(f"      Removed M-Pattern; remaining: {agreeing_names}")
                    else:
                        _emit_gate_event(
                            scan_context,
                            "SETUP_STARS",
                            "block",
                            "M-Pattern only and M5 trend is not aligned",
                        )
                        log_msg("      M-Pattern only, trend not aligned -> skipped")
                        wait_until_next_minute(dashboard)
                        continue

            # v10.0: Adaptive PA_WEIGHT đọc từ KnowledgeBrain
            _pa_context = {
                'zone_stars': zone_stars,
                'pa_count': pa_effective_count,
            }
            # v14: Rename bearish patterns for direction-aware KB/AI/SIM
            try:
                _cact = str(consensus_action or "").lower()
                if _cact == "put" and agreeing_names:
                    _BEARISH_MAP = {"MornStar": "EveningStar", "MorningStar": "EveningStar", "Star": "EveStar", "Piercing": "DarkCloudCover"}
                    agreeing_names = [_BEARISH_MAP.get(_n, _n) for _n in agreeing_names]
            except Exception:
                pass
            setup_stars, setup_reason = _score_setup_v2_adaptive(
                agreeing_names, is_369_present, zone_stars, has_br,
                consensus_action, _pa_context,
            )
            # v15.0 FLOW BOOST
            try:
                _v150_fs = scan_context.get('_v5_flow_signal') if isinstance(scan_context, dict) else None
                if (_v150_fs and isinstance(_v150_fs, dict)
                        and int(setup_stars or 0) < 4
                        and str(_v150_fs.get('direction', '')).lower() == str(consensus_action or '').lower()
                        and float(_v150_fs.get('strength', 0) or 0) >= 0.85):
                    _v150_tok = False
                    if isinstance(tick_info, dict) and tick_info.get('available'):
                        _v150_push = float(tick_info.get('aligned_push_pips', 0) or 0)
                        _v150_vel = float(tick_info.get('velocity_ratio', 0) or 0)
                        _v150_cact = str(consensus_action or '').lower()
                        if _v150_cact == 'call' and _v150_push >= 0.15 and _v150_vel >= 1.0:
                            _v150_tok = True
                        elif _v150_cact == 'put' and _v150_push <= -0.15 and _v150_vel >= 1.0:
                            _v150_tok = True
                    if _v150_tok:
                        setup_stars = int(setup_stars) + 1
                        setup_reason = str(setup_reason or '') + ' + flow_boost'
                        log_msg('      FLOW-BOOST ' + str(consensus_action or '').upper() + ' str>=0.85 + tick_ok -> setup +1* (now ' + str(setup_stars) + '*)', 'trade')
                        if isinstance(scan_context, dict):
                            scan_context['stars'] = setup_stars
            except Exception:
                pass

            # v14: WITH-TREND PRIORITY BONUS
            try:
                _regime_u = str(regime or "").upper()
                _cact_l = str(consensus_action or "").lower()
                _is_with_trend = (
                    (_regime_u == "STRONG_TREND_DOWN" and _cact_l == "put")
                    or (_regime_u == "STRONG_TREND_UP" and _cact_l == "call")
                )
                if _is_with_trend and int(setup_stars or 0) < 4:
                    setup_stars = int(setup_stars) + 1
                    setup_reason = str(setup_reason or "") + " + with_trend(+1*)"
                    try:
                        if isinstance(scan_context, dict):
                            scan_context["stars"] = setup_stars
                    except Exception:
                        pass
                    log_msg(
                        f"      ✅ [WITH-TREND] {regime} + {consensus_action} → +1★ (setup {setup_stars}★)",
                        "trade",
                    )
            except Exception:
                pass

            try:
                _ev_obj = get_pattern_evolver()
                _has_ev_pa = bool(scan_context.get("_evolver_elite_pa"))
                _flow_now = scan_context.get("_v5_flow_signal")
                _has_ev_flow, _ev_flow_wr = _ev_obj.is_elite_flow(_flow_now)
                _has_disc_edge, _disc_wr, _disc_n = evaluate_discovery_edge(scan_context, consensus_action)
                if (_has_ev_pa or (_has_ev_flow and str((_flow_now or {}).get("direction", "")).lower() == consensus_action) or _has_disc_edge) and setup_stars < 4:
                    setup_stars += 1
                    _tag_ev = "Elite-Flow" if _has_ev_flow else ("Elite-PA" if _has_ev_pa else f"Cluster-WR:{_disc_wr:.0%}")
                    setup_reason += f" + [{_tag_ev} +1*]"
                    log_msg(f"      [EVOLVER-PRIORITY] Boost +1* ({_tag_ev}) -> {setup_stars}*", "trade")
            except Exception:
                pass
            try:
                _r_st_now = scan_context.get('_radar_stance')
                _r_fv_now = scan_context.get('_radar_fav_dir')
                if _r_st_now in ("DAO_CHIEU_BIEN", "THUAN_SONG_CALL", "THUAN_SONG_PUT") and _r_fv_now:
                    if consensus_action == _r_fv_now and setup_stars < 4:
                        setup_stars += 1
                        setup_reason += f" + [Radar:{_r_st_now} +1★]"
                        log_msg(f"      🔭 [RADAR-STAR-BOOST] Thuận thế trận [{_r_st_now}] → nâng lên {setup_stars}★", "trade")
                    elif consensus_action != _r_fv_now and setup_stars > 1 and not has_br:
                        _is_main_trend = (
                            (regime == "STRONG_TREND_DOWN" and consensus_action == "put")
                            or (regime == "STRONG_TREND_UP" and consensus_action == "call")
                        )
                        if not _is_main_trend:
                            setup_stars -= 1
                            setup_reason += f" + [Radar-Oppose -1★]"
                            log_msg(f"      🔭 [RADAR-STAR-PENALTY] Ngược thế trận [{_r_st_now}] → hạ còn {setup_stars}★", "warning")
            except Exception:
                pass
            try:
                _tl_now = scan_context.get('_tl_info') if isinstance(scan_context, dict) else None
                if scan_context.get('_flow_live_solo_boost') == consensus_action and setup_stars < 4:
                    setup_stars += 1
                    setup_reason += " + [FLOW-LIVE-SOLO +1★]"
                    log_msg(f"      🌊 [FLOW-LIVE-BOOST] Dòng tiền LIVE str>=0.90 → nâng lên {setup_stars}★", "trade")
                if scan_context.get('_asia_channel_hit') == consensus_action and setup_stars < 4:
                    setup_stars += 1
                    setup_reason += " + [ASIA-CHANNEL +1★]"
                    log_msg(f"      🌏 [ASIA-CHANNEL-BOOST] Bật biên kênh Phiên Á → nâng lên {setup_stars}★", "trade")
                if isinstance(_tl_now, dict) and _tl_now.get('signal') == consensus_action and setup_stars < 4:
                    setup_stars += 1
                    setup_reason += f" + [Trendline:{_tl_now['event']} +1★]"
                    log_msg(f"      📐 [TRENDLINE-BOOST] Đồng thuận {_tl_now['event']} → nâng lên {setup_stars}★", "trade")
            except Exception:
                pass
            multi_pa = pa_effective_count >= 2
            near_zone = near_m1 or near_m5
            can_enter = (setup_stars >= 1 or zone_stars >= 1 or multi_pa
                          or (near_zone and setup_stars >= 0) or has_br)
            if not can_enter:
                scan_context["stars"] = setup_stars
                _emit_gate_event(
                    scan_context,
                    "SETUP_STARS",
                    "block",
                    f"setup too weak: {setup_reason}",
                )
                log_msg(f"      Setup too weak: {setup_reason}")
                wait_until_next_minute(dashboard)
                continue
            scan_context["stars"] = setup_stars

            if (
                swing_retest_action == consensus_action
                and not has_br
                and setup_stars > 0
            ):
                original_stars = setup_stars
                setup_stars = min(4, setup_stars + SWING_RETEST_STAR_BONUS)
                setup_reason += (
                    f" + M1 swing BOS retest (+"
                    f"{setup_stars - original_stars}★)"
                )
                log_msg(
                    f"      ✅ [SWING-RETEST] aligned M1 retest "
                    f"{consensus_action.upper()} → setup "
                    f"{original_stars}★ → {setup_stars}★",
                    "trade",
                )
                scan_context["stars"] = setup_stars

            continuation_reason = "no continuation-only downgrade required"
            if ENABLE_CONTINUATION_DOWNGRADE and setup_stars > 0:
                _cont_names = [n for n in agreeing_names if n in CONTINUATION_PATTERNS]
                _true_rev_names = [n for n in agreeing_names if n in TRUE_REVERSAL_PATTERNS]
                if _cont_names and not _true_rev_names and not has_br:
                    # Preserve continuation setups aligned with the strong trend.
                    _strong_trend_aligned = (
                        (regime == 'STRONG_TREND_UP' and consensus_action == 'call')
                        or (
                            regime == 'STRONG_TREND_DOWN'
                            and consensus_action == 'put'
                        )
                    )
                    if _strong_trend_aligned:
                        _orig_stars = setup_stars
                        setup_stars = max(setup_stars, 2)
                        scan_context["stars"] = setup_stars
                        if setup_stars > _orig_stars:
                            continuation_reason = (
                                f"continuation-only {_cont_names} aligned with {regime} "
                                f"(boosted {_orig_stars}→{setup_stars}★)"
                            )
                            log_msg(
                                f"      ⬆️ [CONT-BOOST] continuation in strong trend "
                                f"aligned ({regime}) → {_orig_stars}★ → {setup_stars}★",
                                "trade",
                            )
                        else:
                            continuation_reason = (
                                f"continuation-only {_cont_names} aligned with {regime}"
                            )
                            log_msg(
                                f"      ✅ [CONT-SKIP] continuation in strong trend "
                                f"aligned ({regime}) → no downgrade",
                                "trade",
                            )
                    else:
                        _has_breakout_ctx = _has_valid_breakout_context(
                            zone, consensus_action
                        )
                        _aligned_edge = find_aligned_touched_edge_zone(
                            (
                                ("M1", touched_zones_list),
                                ("M5", zone_m5.get("touched_zones", [])),
                            ),
                            consensus_action,
                        )
                        if not _has_breakout_ctx and not _aligned_edge:
                            # v8.19 P0-CONT: kiểm tra keep trước khi downgrade
                            _v819_keep = False
                            try:
                                _v819_m5s = str(_m5_zreason) if '_m5_zreason' in dir() else ''
                                _v819_keep = _v819_cont_should_keep(_cont_names, setup_stars, _v819_m5s, False)
                            except Exception as _v819_e:
                                _v819_log('P0-CONT', f'helper err: {_v819_e}', 'warn')
                            if not _v819_keep:
                                _orig_stars = setup_stars
                                setup_stars = max(0, setup_stars - 1)
                                setup_reason += (
                                    f" [-cont {_orig_stars}→{setup_stars}]"
                                )
                                continuation_reason = (
                                    f"continuation-only {_cont_names} has no breakout "
                                    "context or aligned touched edge"
                                )
                                log_msg(
                                    f"      ⚠️ [v8.3 CONT] continuation-only "
                                    f"({_cont_names}) no breakout or aligned edge "
                                    f"→ setup {_orig_stars}★ → {setup_stars}★",
                                    "trade",
                                )
                                if setup_stars == 0:
                                    _emit_gate_event(
                                        scan_context,
                                        "CONTINUATION",
                                        "block",
                                        continuation_reason,
                                    )
                                    log_msg(
                                        "      Setup downgraded to 0★ -> skipped",
                                        "warning",
                                    )
                                    wait_until_next_minute(dashboard)
                                    continue
                            else:
                                _v819_log('P0-CONT', f'KEPT {_cont_names} at {setup_stars}* (m5={_v819_m5s})', 'trade')
                        elif _aligned_edge:
                            continuation_reason = (
                                f"continuation-only {_cont_names} aligned with "
                                f"{_aligned_edge[1]} ({_aligned_edge[0]})"
                            )
                            log_msg(
                                f"      ✅ [CONT-EDGE] continuation "
                                f"({_cont_names}) + {_aligned_edge[1]} "
                                f"aligned → keep {setup_stars}★",
                                "trade",
                            )
                        else:
                            continuation_reason = (
                                f"continuation-only {_cont_names} has valid "
                                "breakout context"
                            )
            _emit_gate_event(
                scan_context,
                "CONTINUATION",
                "pass",
                continuation_reason,
                evaluated=ENABLE_CONTINUATION_DOWNGRADE,
            )

            if _should_downgrade_setup_4(setup_stars, agreeing_names):
                setup_stars = 3
                scan_context["stars"] = setup_stars
                log_msg(
                    "      ⚠️ [SETUP-4-QUALITY] No high-quality pattern "
                    "among Star/MornStar/Mau-M/3Inside/Marubozu/BeltHold "
                    "→ downgrade to 3★",
                    "trade",
                )


            if ENABLE_PA_369_CONTEXT and _needs_369_context(agreeing_names):
                context_touched_zones = (
                    list(touched_zones_list)
                    + list(zone_m5.get("touched_zones", []))
                )
                context_near_zones = (
                    list(near_zones)
                    + list(zone_m5.get("near_zones", []))
                )
                has_context, context_reason = _has_369_or_edge_context(
                    agreeing,
                    context_touched_zones,
                    setup_stars,
                    pa_effective_count,
                    context_near_zones,
                    float(last["close"]),
                )
                if not has_context:
                    reason = (
                        f"{agreeing_names} lacks PA context "
                        f"({context_reason})"
                    )
                    _emit_gate_event(
                        scan_context, "PA_369_CONTEXT", "block", reason
                    )
                    log_msg(
                        f"      ⛔ [PA-369-CONTEXT] {reason} → skip",
                        "warning",
                    )
                    wait_until_next_minute(dashboard)
                    continue
                _emit_gate_event(
                    scan_context,
                    "PA_369_CONTEXT",
                    "pass",
                    context_reason,
                )
                log_msg(
                    f"      ✅ [PA-369-CONTEXT] {context_reason} → pass",
                    "trade",
                )
            elif not ENABLE_PA_369_CONTEXT:
                _emit_gate_event(
                    scan_context,
                    "PA_369_CONTEXT",
                    "pass",
                    "filter disabled",
                    evaluated=False,
                )

            if minor_zone_bias_soft_pass:
                bias_zone_label = zone.get('bias_zone_label')
                if not is_minor_zone_soft_pass_eligible(
                    bias_zone_label,
                    consensus_action,
                    regime,
                    t15,
                    s15,
                    setup_stars,
                    MINOR_ZONE_TREND_OVERRIDE_MIN_STARS,
                ):
                    reason = (
                        f"{minor_zone_bias_soft_pass}; soft-pass requires "
                        f"{MINOR_ZONE_TREND_OVERRIDE_MIN_STARS}★, "
                        f"setup has {setup_stars}★"
                    )
                    _emit_gate_event(scan_context, "ZONE_BIAS", "block", reason)
                    log_msg(
                        f"      ⛔ [ZONE-BIAS-OVERRIDE] {reason} → skip",
                        "warning",
                    )
                    wait_until_next_minute(dashboard)
                    continue
                reason = (
                    f"{minor_zone_bias_soft_pass}; aligned STRONG_TREND and "
                    f"M15; setup {setup_stars}★"
                )
                _emit_gate_event(scan_context, "ZONE_BIAS", "pass", reason)
                log_msg(
                    f"      ✅ [ZONE-BIAS-OVERRIDE] minor zone soft-pass "
                    f"({setup_stars}★, M15 aligned)",
                    "trade",
                )
                minor_zone_soft_pass_reasons.append(minor_zone_bias_soft_pass)

            if minor_zone_entry_soft_passes:
                if setup_stars < MINOR_ZONE_TREND_OVERRIDE_MIN_STARS or (len(pa_patterns_in_agree) == 1 and pa_patterns_in_agree[0] in WEAK_PA_PATTERNS):
                    reason = (
                        f"{', '.join(minor_zone_entry_soft_passes)} counter-zone "
                        f"soft-pass requires "
                        f"{MINOR_ZONE_TREND_OVERRIDE_MIN_STARS}★; "
                        f"setup has {setup_stars}★"
                    )
                    _emit_gate_event(scan_context, "ZONE_ENTRY", "block", reason)
                    log_msg(
                        f"      ⛔ [ZONE-ENTRY] {reason} → skip",
                        "warning",
                    )
                    wait_until_next_minute(dashboard)
                    continue
                reason = (
                    f"minor zones {', '.join(minor_zone_entry_soft_passes)} "
                    f"soft-passed: aligned STRONG_TREND and M15; "
                    f"setup {setup_stars}★"
                )
                _emit_gate_event(scan_context, "ZONE_ENTRY", "pass", reason)
                log_msg(
                    f"      ✅ [ZONE-ENTRY] minor-zone trend soft-pass "
                    f"({setup_stars}★, M15 aligned)",
                    "trade",
                )
                minor_zone_soft_pass_reasons.extend(
                    minor_zone_entry_soft_passes
                )
            # Cho phép 1★ đi tiếp nếu có mẫu mạnh gần Zone hoặc TICK-8S sơ bộ đạt xung lực vàng (để TICK-8S-GOLDEN nâng lên 3★)
            _early_gold_pass = (
                isinstance(_early_tick_8s, dict)
                and _early_tick_8s.get("available")
                and float(_early_tick_8s.get("aligned_push_pips", 0.0) or 0.0) >= 0.30
                and float(_early_tick_8s.get("close_rejection_pips", 0.0) or 0.0) <= 0.05
            )
            _solo_strong_edge = (
                setup_stars == 1
                and any(n in STRONG_TRUE_REVERSAL_PATTERNS for n in agreeing_names)
                and (zone_stars >= 1 or near_m1 or near_m5)
            )
            if setup_stars < 2 and not has_br and not _early_gold_pass and not _solo_strong_edge and not globals().get('HIGH_FREQ_M1_MODE', False):
                log_msg(f"      ⛔ [SETUP-FLOOR] setup {setup_stars}★ < 2★ → skip", "warning")
                wait_until_next_minute(dashboard)
                continue
            _emit_gate_event(
                scan_context,
                "SETUP_STARS",
                "pass",
                (
                    "BreakRetest bypass"
                    if has_br
                    else f"setup {setup_stars} stars meets minimum 2"
                ),
                evaluated=not has_br,
            )

            _m1_rc_res = _check_m1_retest_and_confirmation(
                df,
                zone,
                market_structure,
                consensus_action,
                agreeing_names,
                pa_effective_count,
                brain_mode="default",
            )
            if _m1_rc_res["bonus_stars"] > 0 and setup_stars < 4:
                _old_s_m1 = setup_stars
                setup_stars = min(4, setup_stars + _m1_rc_res["bonus_stars"])
                setup_reason += f" + [M1-CONF +{_m1_rc_res['bonus_stars']}★]"
                scan_context["stars"] = setup_stars
                log_msg(f"      ✅ [M1-RETEST-CONF] {_m1_rc_res['detail']} → {_old_s_m1}★ → {setup_stars}★", "trade")

            log_msg(f"      {'*' * setup_stars} {setup_reason}")

# === MICRO-TICK 8S LAST-SECONDS MOMENTUM (Tính chuẩn 1 lần cho nến hiện tại) ===
            tick_info = tick_tracker.analyze_last_closed_candle(consensus_action, window_sec=8.0)
            # v8.12: TICK REJECTION + WEIGHT (post-alignment, dùng tick_info đã align)
            try:
                if tick_info and tick_info.get('available'):
                    # (1) Reversal tick rejection — block signal ngược tick mạnh
                    _tick_reversal_pats = {'3BarExhaustion','Star','MornStar','LiquiditySweep','Fakey','Pinbar','Doji','Tweezer','3Inside'}
                    if any(_p in _tick_reversal_pats for _p in agreeing_names):
                        _tb, _tr = should_block_by_tick_rejection(consensus_action, tick_info)
                        # v8.15 FIX-2a: block breakout nếu rej >= 0.15p tại zone
                        if not _tb and isinstance(tick_info, dict):
                            try:
                                _f2a_rej = float(tick_info.get('close_rejection_pips', 0.0) or 0.0)
                            except Exception:
                                _f2a_rej = 0.0
                            if _f2a_rej >= 0.15:
                                _f2a_zp = None
                                _f2a_m1c = None
                                _f2a_cact = str(consensus_action).lower()
                                try:
                                    _f2a_zobj = None
                                    for _vn in ('zone_for_stars', 'zone', 'zone_m1', 'nearest_zone'):
                                        _z_c = locals().get(_vn)
                                        if isinstance(_z_c, dict):
                                            _f2a_zobj = _z_c
                                            break
                                    if isinstance(_f2a_zobj, dict):
                                        for _k in ('price', 'level', 'zone_price'):
                                            if _k in _f2a_zobj:
                                                try:
                                                    _f2a_zp = float(_f2a_zobj[_k])
                                                except Exception:
                                                    _f2a_zp = None
                                                break
                                    for _cn in ('candles_m1', 'candles', 'df_m1', 'df'):
                                        _c = locals().get(_cn)
                                        if _c is None:
                                            continue
                                        if hasattr(_c, 'iloc') and len(_c) > 0:
                                            if 'close' in _c.columns:
                                                _f2a_m1c = float(_c['close'].iloc[-1])
                                            elif 'Close' in _c.columns:
                                                _f2a_m1c = float(_c['Close'].iloc[-1])
                                        elif isinstance(_c, list) and _c and isinstance(_c[-1], dict):
                                            _lc = _c[-1].get('close') or _c[-1].get('Close')
                                            if _lc is not None:
                                                _f2a_m1c = float(_lc)
                                        if _f2a_m1c is not None:
                                            break
                                except Exception:
                                    pass
                                _f2a_is_breakout = False
                                if _f2a_zp is not None and _f2a_m1c is not None:
                                    _f2a_buff = 0.2 / 10000.0
                                    if _f2a_cact == 'put' and _f2a_m1c < (_f2a_zp - _f2a_buff):
                                        _f2a_is_breakout = True
                                    elif _f2a_cact == 'call' and _f2a_m1c > (_f2a_zp + _f2a_buff):
                                        _f2a_is_breakout = True
                                if _f2a_is_breakout:
                                    _tb = True
                                    _tr = f"FIX-2a: rej={_f2a_rej:.2f}p >= 0.15p trên breakout {_f2a_cact.upper()}"
                        if _tb:
                            log_msg(f"      ⛔ [TICK-REJECT] {_tr} → skip", "trade")
                            _emit_gate_event(scan_context, "TICK_REJECTION", "block", _tr, evaluated=True)
                            wait_until_next_minute(dashboard)
                            continue
                    # (2) Weight adjustment — điều chỉnh setup_stars theo tick alignment
                    _tw_push = float(tick_info.get('aligned_push_pips', 0))
                    _tw_vel = float(tick_info.get('velocity', tick_info.get('velocity_ratio', 1.0)))
                    _tw_aligns = _tw_push > 0.25 and _tw_vel >= 1.0
                    _tw_opposes = _tw_push < -0.25 and _tw_vel >= 1.0
                    _tw_rej = float(tick_info.get('close_rejection_pips', 0.0) or 0.0)
                    _sig_body_pips = abs(float(last['close']) - float(last['open'])) / PIP_SIZE
                    _is_tick_golden = (_tw_push >= 0.30 and _tw_vel >= 0.85 and _tw_rej <= 0.05 and _sig_body_pips >= 0.35)
                    if _is_tick_golden:
                        _old_stars = setup_stars
                        setup_stars = min(4, max(3, setup_stars + 1))
                        setup_reason += f" + [TICK-8S-GOLDEN {_old_stars}★->{setup_stars}★]"
                        if 'Tick8s_Golden' not in agreeing_names:
                            agreeing_names.append('Tick8s_Golden')
                        if not any(s[0] == 'Tick8s_Golden' for s in agreeing):
                            agreeing.append(('Tick8s_Golden', consensus_action, 'PA'))
                        scan_context["stars"] = setup_stars
                        scan_context["_tick8s_golden"] = True
                        _bypass_f2_volume_by_tick_surge = True
                        log_msg(
                            f"      ⚡🌟 [TICK-8S-GOLDEN] Xung lực vàng (push={_tw_push:+.2f}p, vel={_tw_vel:.2f}x, rej={_tw_rej:.2f}p) "
                            f"→ nâng đặc biệt {_old_stars}★ → {setup_stars}★ & ghi nhận mẫu Tick8s_Golden cho Brain!",
                            "trade",
                        )
                    elif _tw_aligns and setup_stars < 4:
                        _old_stars = setup_stars
                        setup_stars = min(4, setup_stars + 1)
                        log_msg(f"      ⚡ [TICK-WEIGHT] {consensus_action.upper()} aligned (push={_tw_push:+.2f}, vel={_tw_vel:.2f}) → {_old_stars}★→{setup_stars}★", "trade")
                        scan_context["stars"] = setup_stars
                    elif _tw_opposes and setup_stars > 1:
                        _old_stars = setup_stars
                        setup_stars = max(1, setup_stars - 1)
                        log_msg(f"      ⚡ [TICK-WEIGHT] {consensus_action.upper()} opposed (push={_tw_push:+.2f}, vel={_tw_vel:.2f}) → {_old_stars}★→{setup_stars}★", "trade")
                        scan_context["stars"] = setup_stars
            except (NameError, AttributeError, TypeError) as _tr_err:
                logging.warning(f"[TICK-REJECT/WEIGHT] skip: {_tr_err}")

            # === M5 CONFLUENCE GATE (PULLBACK-AWARE + SAFE) ===
            _m5_aligned = (
                (consensus_action == 'call' and trend == 1)
                or (consensus_action == 'put' and trend == -1)
            )
            _m1_rc_passed = bool(
                isinstance(_m1_rc_res, dict)
                and _m1_rc_res.get("m1_retest")
                and _m1_rc_res.get("m1_confirmation")
            )
            _tick_not_fading = not (
                isinstance(tick_info, dict)
                and tick_info.get("is_fading", False)
            )
            
            # FIX v8.9.2: Bỏ "not sideways" và thêm "setup_stars >= 2"
            _indep_pa_count = _count_independent_pa(agreeing_names)
            _solo_strong_flag = (
                _indep_pa_count == 1
                and any(n in STRONG_TRUE_REVERSAL_PATTERNS for n in agreeing_names)
                and (zone_stars >= 1 or near_m1 or near_m5)
            )
            _m5_pullback_safe_bypass = (
                _tick_not_fading
                and (
                    setup_stars >= 2  # <--- THÊM DÒNG NÀY: Cho phép setup >= 2★ đi qua
                    or _get_m1_flip_override(market_structure, consensus_action)
                    or (_m1_rc_passed and setup_stars >= 3)
                    or (zone_stars >= 2 and setup_stars >= 4 and pa_effective_count >= 2)
                )
            )
            if sideways and not _m5_pullback_safe_bypass and not (globals().get("HIGH_FREQ_M1_MODE", False) and _tick_not_fading and setup_stars >= 1):
                reason = (
                    f"M5 sideways block: sideways={sideways}, "
                    f"trend_m5={trend}, action={consensus_action.upper()}, stars={setup_stars}"
                )
                _emit_gate_event(scan_context, "M5_STRICT_TREND", "block", reason)
                log_msg(f"      ⛔ [M5-STRICT] {reason} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=reason)
                continue
                
            _emit_gate_event(
                scan_context,
                "M5_STRICT_TREND",
                "pass",
                f"M5 non-sideways (aligned={_m5_aligned}, pullback_bypass={_m5_pullback_safe_bypass})",
            )
            m5_same_direction = (not sideways and _m5_aligned)
            m5_opposite = (not sideways and not _m5_aligned and trend != 0)
            countertrend_confirmation = "not_required"
            m1_flip_override_emitted = False

            # v8.9: M1 BOS_RETEST trend-flip override.
            # M5 EMA20 lags, so M1 BOS_RETEST confirms a trend flip.
            if m5_opposite and _get_m1_flip_override(
                market_structure, consensus_action
            ):
                log_msg(
                    f"   ✅ [M1-TREND-FLIP] M1 BOS_RETEST confirms "
                    f"{consensus_action.upper()} — bypass counter-M5 "
                    f"(M5 EMA20 lag ~100min)",
                    "trade",
                )
                _emit_gate_event(
                    scan_context,
                    "COUNTERTREND",
                    "pass",
                    "M1 BOS_RETEST trend-flip override",
                )
                m1_flip_override_emitted = True
                m5_opposite = False
            _m1_breakout_confirmed_ct = (
                _m1_rc_passed
                and setup_stars >= 4
                and _has_valid_breakout_context(zone, consensus_action)
            )
            if _m1_breakout_confirmed_ct and m5_opposite:
                countertrend_confirmation = "m1_retest_conf+breakout_4star"
                log_msg(f"      ✅ [M1-BREAKOUT-CT] Setup {setup_stars}★ + M1 Retest/Conf + Breakout đồng chiều → vượt COUNTERTREND", "trade")
                m5_opposite = False
            # v8.9.2: M5 structure flip bypass — CHoCH_RETEST/BOS_RETEST đã xác nhận đảo chiều
            _m5_struct_flip, _m5_struct_reason = _get_m5_structure_flip_override(
                market_structure, consensus_action, setup_stars, min_stars=3,
            )
            if _m5_struct_flip and m5_opposite:
                countertrend_confirmation = _m5_struct_reason
                log_msg(
                    f"      ✅ [M5-STRUCT-FLIP] {_m5_struct_reason} — bypass counter-M5 "
                    f"(M5 EMA20 lag, structure leading)",
                    "trade",
                )
                _emit_gate_event(
                    scan_context,
                    "COUNTERTREND",
                    "pass",
                    _m5_struct_reason,
                )
                m5_opposite = False
            _r_st_u = scan_context.get('_radar_stance') if isinstance(scan_context, dict) else None
            _r_fv_u = scan_context.get('_radar_fav_dir') if isinstance(scan_context, dict) else None
            _t_push_u = float(tick_info.get('aligned_push_pips', 0.0) or 0.0) if isinstance(tick_info, dict) and tick_info.get('available') else 0.0
            _radar_agrees_trend = (
                (
                    _r_st_u == f"THUAN_SONG_{consensus_action.upper()}"
                    and setup_stars >= 3
                )
                or (
                    _r_st_u == "DAO_CHIEU_BIEN"
                    and _r_fv_u == consensus_action
                    and setup_stars >= 3
                    and _t_push_u >= 0.15
                )
            )
            _has_box_br_dir = (
                isinstance(scan_context, dict)
                and scan_context.get('_pending_box_breakout') == consensus_action
            )
            if ((_radar_agrees_trend or _has_box_br_dir) or (isinstance(scan_context, dict) and isinstance(scan_context.get('_tl_info'), dict) and scan_context['_tl_info'].get('signal') == consensus_action and str(scan_context['_tl_info'].get('event', '')).startswith('TL_BREAK_'))) and m5_opposite:
                log_msg(f"      🔭 [RADAR-TREND-UNLOCK] Radar xác nhận [{_r_st_u}] → mở khóa COUNTERTREND", "trade")
                m5_opposite = False

            if ENABLE_COUNTERTREND_CONFIRMATION and m5_opposite and not (globals().get('HIGH_FREQ_M1_MODE', False) or bool(set(agreeing_names) & {'VWAP_MeanRev', 'Tick_Absorption'})):
                # v8.16 AUDIT-1 (NO BEHAVIOR CHANGE): log M15 alignment
                try:
                    _a_dir = "PUT" if "PUT" in str(consensus_action).upper() else "CALL"
                    _a_m15 = None
                    for _vn in ("trend_m15", "_trend_m15", "m15_trend"):
                        _v = locals().get(_vn)
                        if _v is not None:
                            _a_m15 = _v
                            break
                    _a_m5 = None
                    for _vn in ("trend_m5", "_trend_m5", "m5_trend"):
                        _v = locals().get(_vn)
                        if _v is not None:
                            _a_m5 = _v
                            break
                    # v8.17 AUDIT-1-V3: robust lookup via globals+frames+market_structure
                    try:
                        if _a_m15 is None or _a_m5 is None:
                            import sys as _sys_v3
                            _v3_reg = ""
                            _v3_m5 = ""
                            for _scope in (locals(), globals()):
                                for _n in ("regime","regime_name","current_regime","_regime","market_regime"):
                                    if _n in _scope and _scope[_n] is not None:
                                        _v3_reg = str(_scope[_n]).upper()
                                        break
                                if _v3_reg: break
                            if not _v3_reg:
                                for _d in range(1, 8):
                                    try:
                                        _fr = _sys_v3._getframe(_d)
                                        for _n in ("regime","regime_name","current_regime","_regime","market_regime"):
                                            if _n in _fr.f_locals and _fr.f_locals[_n] is not None:
                                                _v3_reg = str(_fr.f_locals[_n]).upper()
                                                break
                                        if _v3_reg: break
                                    except Exception: break
                            if not _v3_reg:
                                for _scope in (locals(), globals()):
                                    for _n in ("market_structure","_market_structure","structure"):
                                        if _n in _scope and isinstance(_scope[_n], dict):
                                            _ms = _scope[_n]
                                            _m15i = _ms.get("M15") or _ms.get("m15") or {}
                                            _m15d = str(_m15i.get("direction") or _m15i.get("trend") or _m15i.get("bias") or "").upper()
                                            if "BULL" in _m15d or "UPTREND" in _m15d:
                                                _v3_reg = "STRONG_TREND_UP"; break
                                            elif "BEAR" in _m15d or "DOWNTREND" in _m15d:
                                                _v3_reg = "STRONG_TREND_DOWN"; break
                                    if _v3_reg: break
                            for _scope in (locals(), globals()):
                                for _n in ("m5_dir","trend_m5","_trend_m5","m5_trend","m5_direction"):
                                    if _n in _scope and _scope[_n] is not None:
                                        _v3_m5 = str(_scope[_n]).upper()
                                        break
                                if _v3_m5: break
                            if not _v3_m5:
                                for _d in range(1, 8):
                                    try:
                                        _fr = _sys_v3._getframe(_d)
                                        for _n in ("m5_dir","trend_m5","_trend_m5","m5_trend"):
                                            if _n in _fr.f_locals and _fr.f_locals[_n] is not None:
                                                _v3_m5 = str(_fr.f_locals[_n]).upper()
                                                break
                                        if _v3_m5: break
                                    except Exception: break
                            if not _v3_m5:
                                for _scope in (locals(), globals()):
                                    for _n in ("market_structure","_market_structure","structure"):
                                        if _n in _scope and isinstance(_scope[_n], dict):
                                            _ms = _scope[_n]
                                            _m5i = _ms.get("M5") or _ms.get("m5") or {}
                                            _m5d = str(_m5i.get("direction") or _m5i.get("trend") or _m5i.get("bias") or "").upper()
                                            if "BULL" in _m5d or "UPTREND" in _m5d:
                                                _v3_m5 = "BULLISH"; break
                                            elif "BEAR" in _m5d or "DOWNTREND" in _m5d:
                                                _v3_m5 = "BEARISH"; break
                                    if _v3_m5: break
                            if _a_m15 is None:
                                if "STRONG_TREND_DOWN" in _v3_reg or "PULLBACK_DOWN" in _v3_reg or "BEARISH" in _v3_reg or "DOWNTREND" in _v3_reg:
                                    _a_m15 = -1
                                elif "STRONG_TREND_UP" in _v3_reg or "PULLBACK_UP" in _v3_reg or "BULLISH" in _v3_reg or "UPTREND" in _v3_reg:
                                    _a_m15 = 1
                            if _a_m5 is None:
                                if any(_k in _v3_m5 for _k in ("TANG","BULL","BULLISH")) or _v3_m5 == "UP":
                                    _a_m5 = 1
                                elif any(_k in _v3_m5 for _k in ("GIAM","BEAR","BEARISH")) or _v3_m5 == "DOWN":
                                    _a_m5 = -1
                    except Exception:
                        pass
                    # v8.17c PART-F-M5-DERIVE: regime encodes M5/M15 pair by construction
                    try:
                        if _a_m5 is None:
                            _pf_reg = ""
                            for _pf_s in (locals(), globals()):
                                for _pf_n in ("regime","regime_name","current_regime","_regime","market_regime"):
                                    if _pf_n in _pf_s and _pf_s[_pf_n] is not None:
                                        _pf_reg = str(_pf_s[_pf_n]).upper()
                                        break
                                if _pf_reg: break
                            if not _pf_reg:
                                import sys as _pf_sys
                                for _pf_d in range(1, 10):
                                    try:
                                        _pf_fr = _pf_sys._getframe(_pf_d)
                                        for _pf_n in ("regime","regime_name","current_regime","_regime","market_regime"):
                                            if _pf_n in _pf_fr.f_locals and _pf_fr.f_locals[_pf_n] is not None:
                                                _pf_reg = str(_pf_fr.f_locals[_pf_n]).upper()
                                                break
                                        if _pf_reg: break
                                    except Exception: break
                            if _pf_reg:
                                if "PULLBACK_DOWN" in _pf_reg:
                                    _a_m5 = 1
                                elif "PULLBACK_UP" in _pf_reg:
                                    _a_m5 = -1
                                elif "STRONG_TREND_DOWN" in _pf_reg:
                                    _a_m5 = -1
                                elif "STRONG_TREND_UP" in _pf_reg:
                                    _a_m5 = 1
                                if _a_m5 is not None:
                                    log_msg(f"      🔬 [M5-DERIVE] regime={_pf_reg} → M5={_a_m5} (derived)", "trade")
                    except Exception as _pf_e:
                        log_msg(f"      ⚠️ [M5-DERIVE] error: {_pf_e}", "warning")
                    _a_pa = locals().get("pa_effective_count", 0) or 0
                    _a_pat = locals().get("pa_patterns_in_agree") or []
                    # v10.x FIX: dùng TRUE_REVERSAL_PATTERNS thay vì _REV list (thiếu OrderBlock, TightBox, Tweezer...)
                    _a_has_rev = any(str(_p) in TRUE_REVERSAL_PATTERNS for _p in _a_pat)
                    _a_m15_aligns = ((_a_dir == "PUT"  and _a_m15 == -1) or
                                     (_a_dir == "CALL" and _a_m15 ==  1))
                    _a_would = (_a_m15_aligns and _a_pa >= 2 and _a_has_rev)
                    _a_emoji = "\U0001F7E2" if _a_would else "\u26AA"
                    log_msg(
                        f"      {_a_emoji} [M15-AUDIT] {_a_dir} | M5={_a_m5} M15={_a_m15} "
                        f"| aligns={_a_m15_aligns} pa_eff={_a_pa} rev={_a_has_rev} "
                        f"| WOULD_OVERRIDE={_a_would}",
                        "trade",
                    )
                except Exception as _a_err:
                    log_msg(f"      \u26A0\uFE0F [M15-AUDIT] error: {_a_err}", "warning")

                has_reversal_confirmation = any(
                    name in TRUE_REVERSAL_PATTERNS for name in agreeing_names
                )
                m1_zone_label = zone.get('m1_zone_label')
                z60_label = (
                    m1_zone_label[0]
                    if m1_zone_label
                    and is_middle_zone_label(m1_zone_label[0], 'minor')
                    else None
                )
                _near_zones_for_ct = zone.get('near_zones', [])
                _min_dist_ct = min(
                    (abs(float(last['close']) - zval) / PIP_SIZE
                     for _lbl, _t, zval in _near_zones_for_ct),
                    default=999.0)
                _confluence_edge_reversal_ok = (
                    zone_is_edge_early
                    and zone_stars >= 2
                    and pa_effective_count >= 1
                    and has_reversal_confirmation
                    and setup_stars >= 3
                    # v9.3 FIX NEAR-EDGE-CT min_dist: chan fallback 999.0p
                    and _min_dist_ct <= 5.0
                )
                _near_edge_countertrend_ok = _confluence_edge_reversal_ok or (
                    zone_is_edge_early
                    and not has_br
                    and pa_effective_count >= 2
                    and has_reversal_confirmation
                    and _min_dist_ct <= 2.0
                    and setup_stars >= 2
                )

                # ═══════════════════════════════════════════════════════════════
                # v7.0 PATCH: Override counter-trend khi setup 4★ + near-edge
                # - Không cần touch zone thực sự (chỉ near <= 1.0p)
                # - pa_eff >= 3 + reversal
                # - M15 structure không phải BEARISH rõ (chỉ MIXED)
                # Lý do: lệnh 21:27 setup 4★ + 5 PA + near 0.95p bị skip sai
                # ═══════════════════════════════════════════════════════════════
                _v7_near_edge_4star_override = False
                try:
                    # Lấy M15 structure
                    _v7_m15_struct = "UNKNOWN"
                    _v7_m15_snapshot = {}
                    if isinstance(market_structure, dict):
                        _v7_m15_snapshot = market_structure.get("M15") or {}
                        _v7_m15_struct = str(_v7_m15_snapshot.get("structure") or "UNKNOWN").upper()
                    _v7_m15_is_strong_bearish = (
                        _v7_m15_struct == "BEARISH" 
                        and consensus_action == "call"
                    )
                    _v7_m15_is_strong_bullish = (
                        _v7_m15_struct == "BULLISH" 
                        and consensus_action == "put"
                    )
                    _v7_m15_opposes_strong = _v7_m15_is_strong_bearish or _v7_m15_is_strong_bullish
                    
                    if (not _near_edge_countertrend_ok
                        and setup_stars >= 4
                        and _min_dist_ct <= 1.0
                        and pa_effective_count >= 3
                        and has_reversal_confirmation
                        and not _v7_m15_opposes_strong):
                        _v7_near_edge_4star_override = True
                        _near_edge_countertrend_ok = True
                        log_msg(
                            f"      ✅ [v7.0 NEAR-EDGE-4STAR] setup={setup_stars}★ "
                            f"dist={_min_dist_ct:.1f}p pa_eff={pa_effective_count} "
                            f"rev=True m15={_v7_m15_struct} → override countertrend",
                            "trade"
                        )
                    elif (not _near_edge_countertrend_ok
                          and setup_stars >= 4
                          and _min_dist_ct <= 1.5
                          and pa_effective_count >= 4
                          and has_reversal_confirmation
                          and not _v7_m15_opposes_strong):
                        # Nới hơn cho setup cực mạnh (5+ PA)
                        _v7_near_edge_4star_override = True
                        _near_edge_countertrend_ok = True
                        log_msg(
                            f"      ✅ [v7.0 NEAR-EDGE-4STAR-EXTREME] setup={setup_stars}★ "
                            f"dist={_min_dist_ct:.1f}p pa_eff={pa_effective_count} "
                            f"rev=True m15={_v7_m15_struct} → override countertrend",
                            "trade"
                        )
                except Exception as _v7_err:
                    log_msg(f"      ⚠ [v7.0 NEAR-EDGE-4STAR] error: {_v7_err}", "warning")
                _m5_confirmed_dir = (
                    (consensus_action == 'put' and ('BREAKOUT DOWN' in _m5_zreason or 'RETEST_DOWN_OK' in _m5_zreason))
                    or (consensus_action == 'call' and ('BREAKOUT UP' in _m5_zreason or 'RETEST_UP_OK' in _m5_zreason))
                )
                if _near_edge_countertrend_ok:
                    countertrend_confirmation = (
                        f"near_edge_z({_min_dist_ct:.1f}p)+"
                        f"{pa_effective_count}PA_incl_reversal"
                    )
                    log_msg(
                        f"      ✅ [v8.7 NEAR-EDGE-CT] countertrend OK: near edge "
                        f"({_min_dist_ct:.1f}p) + {pa_effective_count} PA incl reversal",
                        "trade"
                    )
                elif (
                    ENABLE_Z60_COUNTERTREND_CONFIRMATION
                    and z60_label is not None
                    and not _m5_confirmed_dir
                    and not (setup_stars >= 3 and (pa_effective_count >= 2 or t15 == (-1 if consensus_action == 'put' else 1)))
                ):
                    z60_confirmed = is_middle_zone_countertrend_confirmed(
                        z60_label,
                        consensus_action,
                        zone.get('zone_event'),
                        candle_close=float(last['close']),
                        independent_pa_count=pa_effective_count,
                        has_reversal_pattern=has_reversal_confirmation,
                        min_pa_count=COUNTERTREND_MIN_PA_CONFIRMATIONS,
                    )
                    if z60_confirmed:
                        countertrend_confirmation = (
                            "z60_retest_or_false_breakout+independent_reversal_pa"
                        )
                    else:
                        countertrend_confirmation = "blocked"
                        reason = (
                            f"M5 opposes {consensus_action.upper()} at {z60_label}; "
                            f"require matching z60 retest/false-breakout and "
                            f"{COUNTERTREND_MIN_PA_CONFIRMATIONS} independent PA "
                            "including a reversal pattern"
                        )
                        log_msg(
                            f"      ⛔ [Z60-COUNTERTREND] {reason} → skip",
                            "warning",
                        )
                        _emit_gate_event(
                            scan_context,
                            "COUNTERTREND",
                            "block",
                            reason,
                        )
                        wait_until_next_minute(dashboard)
                        continue
                elif (
                    is_countertrend_confirmation_sufficient(
                        has_break_retest=has_br,
                        zone_is_edge=zone_is_edge_early,
                        zone_stars=zone_stars,
                        independent_pa_count=pa_effective_count,
                        has_reversal_pattern=has_reversal_confirmation,
                        min_pa_count=COUNTERTREND_MIN_PA_CONFIRMATIONS,
                    )
                    or (
                        setup_stars >= 3
                        and (zone_is_edge_early or zone_stars >= 1)
                        and isinstance(_early_tick_8s, dict)
                        and float(_early_tick_8s.get('aligned_push_pips', 0.0) or 0.0) >= 0.25
                    )
                ):
                    countertrend_confirmation = (
                        "break_retest" if has_br else "edge_zone+independent_reversal_pa"
                    )
                else:
                    countertrend_confirmation = "blocked"
                    reason = (
                        f"M5 opposes {consensus_action.upper()}; require valid B&R "
                        f"or edge-zone confirmation + {COUNTERTREND_MIN_PA_CONFIRMATIONS} "
                        "independent PA including a reversal pattern"
                    )
                    log_msg(f"      ⛔ [COUNTERTREND] {reason} → skip", "warning")
                    _emit_gate_event(
                        scan_context,
                        "COUNTERTREND",
                        "block",
                        reason,
                    )
                    wait_until_next_minute(dashboard)
                    continue
                _emit_gate_event(
                    scan_context,
                    "COUNTERTREND",
                    "pass",
                    f"countertrend confirmation: {countertrend_confirmation}",
                )
            else:
                # v8.9: avoid a duplicate pass event after the flip override.
                if not m1_flip_override_emitted:
                    _emit_gate_event(
                        scan_context,
                        "COUNTERTREND",
                        "pass",
                        "countertrend confirmation not required or disabled",
                        evaluated=False,
                    )

            m5_m15_conflict = False
            if ENABLE_M15_TREND and t15 is not None and not s15 and t15 != 0:
                m5_m15_conflict = ((trend == 1 and t15 == -1) or (trend == -1 and t15 == 1))

            weak_only_pa = (len(pa_patterns_in_agree) == 1
                             and pa_patterns_in_agree[0] in WEAK_PA_PATTERNS
                             and not has_mau_M)
            no_zone_confirmation = (not is_369_present and zone_stars == 0
                                     and not zone.get('bias') and not has_mau_M and not has_br)
            f3_weak_pa_exception = (weak_only_pa and setup_stars >= 2
                                     and zone_stars >= 1 and m5_same_direction)

            override, override_reason = should_override_filter(
                agreeing_names, zone_stars, pa_effective_count,
                consensus_action, regime, session, 
                zone_is_edge=zone_is_edge_early,
                touched_zones=zone.get('touched_zones', []))   # ← THÊM
            if has_br:
                override = True
                override_reason = "Break_Retest_Bypass"
            if override:
                log_msg(f"      🟢 OVERRIDE: {override_reason}")

            # Chốt chặn bắt dao rơi (FALLING-KNIFE-GUARD): Sau nến sốc >= 2.2 ATR, cấm bắt đáy/đỉnh non bằng Tweezer/Pinbar/LiqSweep đơn lẻ
            _prev_rng_pips = abs(float(prev["high"]) - float(prev["low"])) / PIP_SIZE
            _prev_dir_knife = "put" if float(prev["close"]) < float(prev["open"]) else "call"
            _atr_k_now = max(float(atr_params.get("atr_pips", 1.0) or 1.0), 0.1)
            _strong_multi_rev = any(n in {"Engulfing", "3Inside", "MornStar", "EveningStar", "Star"} for n in agreeing_names)
            if (_prev_rng_pips / _atr_k_now) >= 2.2 and consensus_action != _prev_dir_knife and not _strong_multi_rev:
                _knf_msg = f"Nến trước vừa giật sốc {_prev_rng_pips:.1f}p ({_prev_rng_pips/_atr_k_now:.1f}x ATR) → cấm bắt dao rơi {consensus_action.upper()} bằng {agreeing_names}"
                _emit_gate_event(scan_context, "FALLING_KNIFE_GUARD", "block", _knf_msg)
                log_msg(f"      ⛔ [FALLING-KNIFE-GUARD] {_knf_msg} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=_knf_msg)
                continue

            # === MICRO-TICK 8S VALIDATION ===
            if tick_info.get("available"):
                log_msg(
                    f"      ⚡ [TICK-8S] push={tick_info['aligned_push_pips']:+.2f}p | "
                    f"vel={tick_info['velocity_ratio']:.2f}x | rej={tick_info['close_rejection_pips']:.2f}p | "
                    f"surge={tick_info['is_surging']} fade={tick_info['is_fading']}",
                    "trade",
                )
                _sig_body_pips = abs(float(last['close']) - float(last['open'])) * 10000.0
                _min_body_dyn = max(0.35, min(0.65, float(atr_params['atr_pips']) * 0.40))
                _tb_bypass, _tb_byp_reason = _should_bypass_thin_body(
                    {
                        "agreeing_names": agreeing_names,
                        "override_active": override,
                        "setup_stars": setup_stars,
                    },
                    tick_info.get("aligned_push_pips", 0.0),
                )
                if _sig_body_pips < _min_body_dyn and tick_info.get("aligned_push_pips", 0.0) < 0.10 and not (_tb_bypass and (zone_stars >= 1 or near_m1 or near_m5 or setup_stars >= 4) and _sig_body_pips >= 0.20):
                    log_msg(
                        f"      ⛔ [THIN-BODY] Signal candle body too thin ({_sig_body_pips:.2f}p < {_min_body_dyn:.2f}p) "
                        f"with weak 8s momentum ({tick_info.get('aligned_push_pips', 0.0):+.2f}p) → skip",
                        "warning",
                    )
                    wait_until_next_minute(dashboard)
                    continue
                elif _sig_body_pips < _min_body_dyn and _tb_bypass and (zone_stars >= 1 or near_m1 or near_m5 or setup_stars >= 4) and _sig_body_pips >= 0.20:
                    log_msg(f"      ✅ [THIN-BODY-BYPASS] {_tb_byp_reason} tại biên Zone (body={_sig_body_pips:.2f}p) → pass", "trade")
                if tick_info.get("is_fading") or (float(tick_info.get("aligned_push_pips", 0.0) or 0.0) <= -0.25 and float(tick_info.get("close_rejection_pips", 0.0) or 0.0) >= 0.25):
                    _f_push = float(tick_info.get("aligned_push_pips", 0.0) or 0.0)
                    _f_rej = float(tick_info.get("close_rejection_pips", 0.0) or 0.0)
                    _flip_dir = "put" if consensus_action == "call" else "call"
                    _can_smart_flip = False
                    if (zone_stars >= 1 or zone_is_edge_early) and _f_push <= -0.35 and _f_rej >= 0.25 and '_mp_brain' in globals() and _mp_brain is not None:
                        try:
                            _mp_flip_chk = _mp_brain.query(df['close'].values[-60:], _flip_dir)
                            if _mp_flip_chk.get('ready') and float(_mp_flip_chk.get('win_prob', 0.0)) >= 0.58:
                                _can_smart_flip = True
                                consensus_action = _flip_dir
                                agreeing_names = ["LiquiditySweep", "BreakRetest"]
                                setup_stars = max(3, setup_stars)
                                scan_context["direction"] = consensus_action.upper()
                                scan_context["patterns"] = agreeing_names
                                scan_context["pattern"] = "LiquiditySweep"
                                scan_context["stars"] = setup_stars
                                tick_info = tick_tracker.analyze_last_closed_candle(consensus_action, window_sec=8.0)
                                log_msg(
                                    f"      🔄⚡ [SMART-FADE-FLIP] Bẫy phá vỡ giả tại biên Zone (push={_f_push:+.2f}p, rej={_f_rej:.2f}p) + "
                                    f"MP-60D({consensus_action.upper()})={float(_mp_flip_chk['win_prob']):.1%} >= 58% → ĐẢO CHIỀU sang {consensus_action.upper()}!",
                                    "trade",
                                )
                        except Exception:
                            pass
                    if not _can_smart_flip:
                        log_msg(
                            f"      ⛔ [TICK-FADE] Final 8s reversed/wick rejected "
                            f"(push={_f_push:+.2f}p, rej={_f_rej:.2f}p) → skip",
                            "warning",
                        )
                        wait_until_next_minute(dashboard)
                        continue
                if tick_info.get("velocity_ratio", 1.0) < 0.45 and float(tick_info.get("aligned_push_pips", 0.0)) <= 0.0 and not (globals().get("HIGH_FREQ_M1_MODE", False) and _sig_body_pips >= 0.25 and float(tick_info.get("aligned_push_pips", 0.0)) >= 0.0):
                    log_msg("      ⛔ [TICK-DEAD] Final 8s stalled with low momentum (vel < 0.45x, push ~ 0p) → skip", "warning")
                    wait_until_next_minute(dashboard)
                    continue
                _is_with_strong_tr = (
                    (regime == "STRONG_TREND_UP" and consensus_action == "call")
                    or (regime == "STRONG_TREND_DOWN" and consensus_action == "put")
                )
                _stall_push_limit = -0.22 if _is_with_strong_tr else 0.0
                if (
                    pa_effective_count <= 1
                    and not has_br
                    and float(tick_info.get("aligned_push_pips", 0.0)) <= _stall_push_limit
                    and float(tick_info.get("close_rejection_pips", 0.0)) >= 0.15
                ):
                    log_msg(
                        f"      ⛔ [TICK-STALL-REJ] Single-PA stalled in final 8s "
                        f"(push={tick_info['aligned_push_pips']:+.2f}p, rej={tick_info['close_rejection_pips']:.2f}p) → skip",
                        "warning",
                    )
                    wait_until_next_minute(dashboard)
                    continue
                _t_rej_dom = float(tick_info.get("close_rejection_pips", 0.0) or 0.0)
                _z60_val = float(zone.get("nearest") or 0.0)
                _px_z60 = float(last["close"])
                _open_z60 = float(last["open"])
                _z60_dist_pips = abs(_px_z60 - _z60_val) / PIP_SIZE
                _t_push_z60 = float(tick_info.get("aligned_push_pips", 0.0) or 0.0)
                _is_at_z60 = (
                    "z60" in str(zone.get("nearest_label") or "").lower()
                    and _z60_dist_pips <= 0.85
                    and not zone_is_edge_early
                    and regime not in ("STRONG_TREND_UP", "STRONG_TREND_DOWN")
                )
                if _is_at_z60 and not globals().get('HIGH_FREQ_M1_MODE', False):
                    # Phân biệt: (A) Cây nến vừa mới đâm xuyên z60 (rủi ro 50/50 hồi test) vs (B) Cây nến đã Retest giữ vững z60
                    _is_first_cross = (
                        (consensus_action == "call" and _open_z60 <= _z60_val < _px_z60)
                        or (consensus_action == "put" and _open_z60 >= _z60_val > _px_z60)
                    )
                    _is_z60_retest_hold = (
                        (consensus_action == "call" and _open_z60 > _z60_val and float(last["low"]) <= _z60_val + 0.15 * PIP_SIZE and _px_z60 >= _z60_val + 0.30 * PIP_SIZE)
                        or (consensus_action == "put" and _open_z60 < _z60_val and float(last["high"]) >= _z60_val - 0.15 * PIP_SIZE and _px_z60 <= _z60_val - 0.30 * PIP_SIZE)
                    )
                    # Kiểm tra nến M5 đang hình thành phải đồng màu
                    _m5_sl_z = df[df["from"] >= (float(last["from"]) - (float(last["from"]) % 300.0))] if "from" in df.columns else df.iloc[-2:]
                    _m5_open_z = float(_m5_sl_z.iloc[0]["open"]) if len(_m5_sl_z) else _open_z60
                    _m5_same_col = (consensus_action == "call" and _px_z60 > _m5_open_z) or (consensus_action == "put" and _px_z60 < _m5_open_z)

                    _z60_retest_ok = _is_z60_retest_hold and _m5_same_col and _t_push_z60 >= 0.30 and _t_rej_dom <= 0.05 and setup_stars >= 3
                    _z60_impulse_2m_ok = _is_first_cross and _m5_same_col and (_z60_dist_pips >= 0.45) and _t_push_z60 >= 0.45 and _t_rej_dom <= 0.05 and setup_stars >= 3

                    if _z60_retest_ok:
                        log_msg(
                            f"      ✅ [Z60-RETEST-PASS] Đã Retest giữ vững z60 ({_z60_dist_pips:.2f}p) + M5 đồng màu + "
                            f"Tick sạch (push={_t_push_z60:+.2f}p) → vào lệnh 1m!",
                            "trade",
                        )
                    elif _z60_impulse_2m_ok:
                        scan_context["_force_2m_expiry"] = True
                        log_msg(
                            f"      ✅ [Z60-CROSS-2M] Vừa xuyên z60 ({_z60_dist_pips:.2f}p) + M5 đồng màu + "
                            f"Tick bùng nổ (push={_t_push_z60:+.2f}p) → đi 2m tránh nhịp hồi test 50/50!",
                            "trade",
                        )
                    else:
                        _z60_msg = (
                            f"Vùng giằng co/50-50 quanh z60 (dist={_z60_dist_pips:.2f}p, first_cross={_is_first_cross}, "
                            f"retest={_is_z60_retest_hold}, push={_t_push_z60:+.2f}p) → skip"
                        )
                        _emit_gate_event(scan_context, "Z60_NO_TRADE_ZONE", "block", _z60_msg)
                        log_msg(f"      ⛔ [Z60-CHOP-GUARD] {_z60_msg}", "warning")
                        wait_until_next_minute(dashboard, signal_reason=_z60_msg)
                        continue
                _t_push_z0 = float(tick_info.get("aligned_push_pips", 0.0) or 0.0)
                _e20_z0 = float(df["close"].ewm(span=20, adjust=False).mean().iloc[-1])
                _e50_z0 = float(df["close"].ewm(span=50, adjust=False).mean().iloc[-1])
                _px_z0 = float(last["close"])
                _opp_ema_z0 = (consensus_action == "call" and _px_z0 < _e20_z0 < _e50_z0) or (consensus_action == "put" and _px_z0 > _e20_z0 > _e50_z0)
                if zone_stars == 0 and not has_br and _opp_ema_z0 and _t_push_z0 <= 0.05 and not tick_info.get("is_surging"):
                    _z0_msg = f"Ngược cả EMA20/50 khi chưa chạm biên Zone (zone=0★) + Tick 8s đứng im (push={_t_push_z0:+.2f}p)"
                    _emit_gate_event(scan_context, "ZERO_ZONE_STALL_GUARD", "block", _z0_msg)
                    log_msg(f"      ⛔ [ZERO-ZONE-STALL] {_z0_msg} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_z0_msg)
                    continue
                _t_push_dom = float(tick_info.get("aligned_push_pips", 0.0) or 0.0)
                if _t_rej_dom >= 0.15 and _t_rej_dom > _t_push_dom and not tick_info.get("is_surging"):
                    _rdom_msg = f"Râu từ chối 8s cuối áp đảo lực đẩy (rej={_t_rej_dom:.2f}p > push={_t_push_dom:+.2f}p)"
                    _emit_gate_event(scan_context, "TICK_REJ_DOMINANCE", "block", _rdom_msg)
                    log_msg(f"      ⛔ [TICK-REJ-DOMINANCE] {_rdom_msg} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_rdom_msg)
                    continue

                _m_push = float(tick_info.get("aligned_push_pips", 0.0) or 0.0)
                _m_vel = float(tick_info.get("velocity_ratio", 0.0) or 0.0)
                _m_rej = float(tick_info.get("close_rejection_pips", 0.0) or 0.0)
                _m_surge = bool(tick_info.get("is_surging", False))

                _tick_branch_momentum = (_m_push >= 0.12 and _m_vel >= 0.55 and _m_rej <= 0.10)
                _tick_branch_bounce = ((zone_stars >= 1 or near_m1 or near_m5) and setup_stars >= 3 and _m_push >= -0.05 and _m_vel >= 0.55 and _m_rej <= 0.08)

                _tick_branch_4star_fast = (setup_stars >= 4 and pa_effective_count >= 3 and _m_push >= 0.15 and _m_vel >= 1.80 and _m_rej <= 0.15)
                _is_aligned_st_gate = (regime == "STRONG_TREND_UP" and consensus_action == "call") or (regime == "STRONG_TREND_DOWN" and consensus_action == "put")
                _tick_branch_strong_trend = (_is_aligned_st_gate and setup_stars >= 4 and _m_push >= 0.30 and _m_vel >= 1.20 and _m_rej <= 0.25)
                _tick_branch_big_push = (_m_push >= 0.35 and _m_rej <= 0.05 and _m_vel >= 0.20)
                _tick_branch_hfc = (globals().get("HIGH_FREQ_M1_MODE", False) and _m_push >= -0.05 and _m_rej <= 0.15)
                if not (_tick_branch_momentum or _tick_branch_bounce or _tick_branch_4star_fast or _tick_branch_strong_trend or _tick_branch_big_push or _tick_branch_hfc or (_m_surge and _m_rej <= 0.10)):
                    _tk_gate_msg = f"TICK-8S không đạt chuẩn vào lệnh (push={_m_push:+.2f}p, vel={_m_vel:.2f}x, rej={_m_rej:.2f}p, zone={zone_stars}★)"
                    _emit_gate_event(scan_context, "TICK_8S_MANDATORY", "block", _tk_gate_msg)
                    log_msg(f"      ⛔ [TICK-8S-GATE] {_tk_gate_msg} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_tk_gate_msg)
                    continue

                if tick_info.get("is_surging") and setup_stars >= 2:
                    _bypass_f2_volume_by_tick_surge = True
                    log_msg(
                        f"      🚀 [TICK-SURGE] Strong final 8s momentum "
                        f"(push={tick_info.get('aligned_push_pips', 0):+.2f}p) "
                        "→ strict F2 qualification still required",
                        "trade",
                    )

#============ candle_score_res ============
            candle_score_res = None
            if ENABLE_CONTINUOUS_CANDLE_SCORE:
                _has_pa_for_score = bool(pa_effective_count >= 1 or has_br or is_369_present)
                candle_score_res = _build_continuous_score_payload(
                    last_row=last.to_dict(),
                    atr_params=atr_params,
                    regime=regime,
                    trend=trend,
                    sideways=sideways,
                    market_structure=market_structure,
                    zone=zone,
                    sideways_diag=_last_sideways_diag,
                    tick_info_obj=tick_info if isinstance(tick_info, dict) else None,
                    has_pa=_has_pa_for_score,
                    target_side=consensus_action,
                    pip_size=PIP_SIZE,
                )
                _bd = candle_score_res["breakdown"]
                log_msg(
                    f"      📐 [CANDLE-SCORE] {candle_score_res['score']:.2f}/10 "
                    f"({candle_score_res['stars']}★) | "
                    f"M={_bd['momentum']:.2f} S={_bd['structure']:.2f} "
                    f"Z={_bd['zone']:.2f} B={_bd['bonus']:.2f} "
                    f"(bodyATR={_bd['body_atr']:.2f}, bodyR={_bd['body_ratio']:.2f})",
                    "trade",
                )
                
                # v12.0-FIX2: Body filter — block body yếu + không surge
                try:
                    _v120_body_r = candle_score_res['breakdown'].get('body_ratio', 1.0)
                    _v120_surge = False
                    if isinstance(tick_info, dict) and tick_info.get('available'):
                        _v120_surge = bool(tick_info.get('is_surging', False)) or bool(scan_context.get('_tick8s_golden', False))
                    _is_wick_reversal_ok = (
                        any(n in (_THIN_BODY_REVERSAL_PATTERNS | {'369-Pinbar', '369-Fakey'}) for n in agreeing_names)
                        and (zone_stars >= 1 or setup_stars >= 3)
                    )
                    if _v120_body_r < 0.50 and not _v120_surge and not _is_wick_reversal_ok:
                        _mp_rescue = False
                        if '_mp_brain' in globals() and _mp_brain is not None and zone_stars >= 1:
                            try:
                                _mp_chk = _mp_brain.query(df['close'].values[-60:], consensus_action)
                                if _mp_chk.get('ready') and float(_mp_chk.get('win_prob', 0.0)) >= 0.62:
                                    _mp_rescue = True
                                    log_msg(f"      🧬 [MP-BODY-RESCUE] Nến thân nhỏ (bodyR={_v120_body_r:.2f}) nhưng MP-60D={float(_mp_chk['win_prob']):.1%} >= 62% tại Zone → cho phép đi tiếp!", "trade")
                            except Exception:
                                pass
                        if not _mp_rescue:
                            _v120_reason = f"bodyR={_v120_body_r:.2f} < 0.50 + no tick surge"
                            _emit_gate_event(scan_context, "BODY_QUALITY", "block", _v120_reason)
                            log_msg(f"      ⛔ [v12.0-FIX2] {_v120_reason} → skip", "warning")
                            wait_until_next_minute(dashboard)
                            continue
                    elif _v120_body_r >= 0.12 and _v120_body_r < 0.50 and _is_wick_reversal_ok and ((_v120_body_r >= 0.25 and float(tick_info.get("velocity_ratio", 1.0) or 1.0) >= 0.45) or bool(scan_context.get("_tick8s_golden"))):
                        log_msg(f"      ✅ [WICK-REV-PASS] Cho phép nến rút râu/Pinbar (bodyR={_v120_body_r:.2f}, golden={bool(scan_context.get('_tick8s_golden'))}) với {agreeing_names}", "trade")
                    elif _v120_body_r < 0.50:
                        _v120_reason = f"Doji/thân siêu mỏng (bodyR={_v120_body_r:.2f} < 0.25) hoặc Tick quá chậm (vel={float(tick_info.get('velocity_ratio', 0)):.2f}x)"
                        _emit_gate_event(scan_context, "BODY_QUALITY", "block", _v120_reason)
                        log_msg(f"      ⛔ [DOJI-WICK-GUARD] {_v120_reason} → skip", "warning")
                        wait_until_next_minute(dashboard)
                        continue
                    _v120_body_filter_applied = True
                except Exception as _v120_err:
                    log_msg(f"      ⚠ [v12.0-FIX2] error: {_v120_err}", "warning")

            # ═══════════════════════════════════════════════════════════════
            # v8.0-FIX3: TIGHT-BOX filter
            # Breakout cùng hướng → +1★ | ngược hướng → skip
            # ═══════════════════════════════════════════════════════════════
            try:
                _tb_ev = box_event
                if _tb_ev:
                    setup_stars, _tb_block, _tb_reason = _v8_tight_box_filter(
                        _tb_ev, consensus_action, setup_stars
                    )
                    if _tb_block:
                        log_msg(f"      ⛔ [v8.0-FIX3] TIGHT-BOX {_tb_reason} → skip", "warning")
                        _emit_gate_event(
                            scan_context, "TIGHT_BOX", "block", _tb_reason
                        )
                        wait_until_next_minute(dashboard)
                        continue
                    elif "+1" in _tb_reason:
                        log_msg(f"      ✅ [v8.0-FIX3] TIGHT-BOX {_tb_reason}", "trade")
                        scan_context["stars"] = setup_stars
            except Exception as _tb_err:
                log_msg(f"      ⚠ [v8.0-FIX3] TIGHT-BOX error: {_tb_err}", "warning")

            if candle_score_res is not None:
                if (
                    candle_score_res["score"] >= CONTINUOUS_SCORE_BOOST_THRESHOLD
                    and setup_stars in (2, 3)
                    and not sideways
                ):
                    _prev_stars = setup_stars
                    setup_stars = min(4, setup_stars + 1)
                    setup_reason += f" + [SCORE {candle_score_res['score']:.1f} +1★]"
                    scan_context["stars"] = setup_stars
                    log_msg(
                        f"      🌟 [CANDLE-SCORE-BOOST] Điểm nến xuất sắc "
                        f"({candle_score_res['score']:.2f}/10) → nâng {_prev_stars}★ → {setup_stars}★",
                        "trade",
                    )
                elif candle_score_res["score"] < 4.8 and setup_stars >= 4 and not has_br and not bool(set(agreeing_names) & {"Tick8s_Golden", "Tick_Absorption", "VWAP_MeanRev"}):
                    setup_stars = 3
                    scan_context["stars"] = 3
                    log_msg(
                        f"      ⚠️ [CANDLE-SCORE-CAP] Điểm nến thấp ({candle_score_res['score']:.2f}/10 < 4.8) → hạ từ 4★ xuống 3★",
                        "trade",
                    )
                elif (
                    candle_score_res["score"] < CONTINUOUS_SCORE_MIN_HARD_BLOCK
                    and not has_br
                    and setup_stars <= 2
                ):
                    reason = (
                        f"Continuous candle score too low: "
                        f"{candle_score_res['score']:.2f}/10 < {CONTINUOUS_SCORE_MIN_HARD_BLOCK:.1f}"
                    )
                    _emit_gate_event(scan_context, "CANDLE_CONTINUOUS_SCORE", "block", reason)
                    log_msg(f"      ⛔ [CANDLE-SCORE] {reason} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=reason)
                    continue
            # === 16D SIMILARITY BRAIN EVALUATION (Dùng chung _compute_sim_features với ShadowMode) ===
# === BOX BREAKOUT BONUS (v8.13) ===
            _box_dir_pending = scan_context.get('_pending_box_breakout') if isinstance(scan_context, dict) else None
            if _box_dir_pending and _box_dir_pending == consensus_action:
                _old_stars_box = setup_stars
                setup_stars = min(4, setup_stars + 1)
                setup_reason += ' + [BOX-BREAK +1★]'
                if 'TightBoxBreakout' not in agreeing_names:
                    agreeing_names.append('TightBoxBreakout')
                scan_context['stars'] = setup_stars
                log_msg(
                    f'      ✅ [BOX-BREAK] Direction matches consensus → '
                    f'{_old_stars_box}★ → {setup_stars}★',
                    'trade',
                )
            if isinstance(scan_context, dict):
                scan_context.pop('_pending_box_breakout', None)

            _sim_features = _compute_sim_features(
                df=df,
                last=last,
                atr_params=atr_params,
                zone=zone,
                m5_strength=m5_strength if 'm5_strength' in locals() else 0.5,
                m15_strength=m15_strength if 'm15_strength' in locals() else 0.5,
                tick_info=tick_info,
                df_m15=df_m15_closed,
                news_distance_min=abs(_cal_dist_min),
            )
            # === AI-META SHADOW LEARNING (patch5) ===
            try:
                if _ai_meta_labeler is not None and hasattr(_ai_meta_labeler, 'add_shadow_record') and '_sim_features' in locals():
                    if '_ai_shadow_queue' not in globals():
                        globals()['_ai_shadow_queue'] = []
                    globals()['_ai_shadow_queue'].append({
                        'features': dict(_sim_features),
                        'side': consensus_action,
                        'ref_price': float(last['close']),
                        'ts': time.time(),
                    })
                    _ai_now_ts = time.time()
                    _ai_pending = []
                    _ai_labeled_count = 0
                    for _ai_s in globals()['_ai_shadow_queue']:
                        if _ai_now_ts - _ai_s['ts'] >= 60:
                            _ai_cur_price = float(last['close'])
                            if _ai_s['side'] == 'call':
                                _ai_outcome = 'win' if _ai_cur_price > _ai_s['ref_price'] else 'loss'
                            else:
                                _ai_outcome = 'win' if _ai_cur_price < _ai_s['ref_price'] else 'loss'
                            try:
                                _ai_meta_labeler.add_shadow_record(_ai_s['features'], _ai_s['side'], _ai_outcome)
                                _st_kind = "breakout" if any(k in str(_ai_s.get('pats', '')) for k in ('Marubozu', 'Breakout', 'ThreeMethods', 'BullCont', 'BearCont')) else "reversal"
                                _update_intraday_personality(_st_kind, _ai_outcome == 'win')
                                _ai_labeled_count += 1
                            except Exception as _e:
                                log_msg(f"      AI-SHADOW write error: {_e}", "warning")
                        else:
                            _ai_pending.append(_ai_s)
                    globals()['_ai_shadow_queue'] = _ai_pending
                    if _ai_labeled_count > 0:
                        log_msg(f"      AI-SHADOW +{_ai_labeled_count} labeled", "trade")
                        if '_ai_shadow_since_train' not in globals():
                            globals()['_ai_shadow_since_train'] = 0
                        globals()['_ai_shadow_since_train'] += _ai_labeled_count
                        if globals()['_ai_shadow_since_train'] >= 10:
                            try:
                                if _ai_meta_labeler.train_with_shadow():
                                    log_msg(f"      AI-META-RETRAIN-SHADOW samples={_ai_meta_labeler.trained_samples}", "trade")
                                    globals()['_ai_shadow_since_train'] = 0
                            except Exception as _e:
                                log_msg(f"      AI-META-RETRAIN-SHADOW error: {_e}", "warning")
            except Exception as _e:
                pass
            if _ai_meta_labeler is not None:
                if True:  # [v20.x] Always run (MP-Brain primary)
                    # AI-META-RETRAIN controlled (patch4)
                    _ai_meta_labeler.maybe_retrain_async(0)  # v20.x: SIM disabled
                    if '_ai_last_trained' not in globals():
                        globals()['_ai_last_trained'] = 0
                    _ai_cur_samples = int(getattr(_ai_meta_labeler, 'trained_samples', 0) or 0)
                    if _ai_cur_samples > globals()['_ai_last_trained']:
                        globals()['_ai_last_trained'] = _ai_cur_samples
                        log_msg(f'      AI-META-RETRAIN trained_samples={_ai_cur_samples}', 'trade')
                    if '_ai_status_ts' not in globals():
                        globals()['_ai_status_ts'] = 0
                    if time.time() - globals()['_ai_status_ts'] > 900:
                        log_msg(f'      AI-META-STATUS samples={_ai_cur_samples} ready={_ai_meta_labeler.is_ready()}', 'trade')
                        globals()['_ai_status_ts'] = time.time()
                if _ai_meta_labeler.is_ready():
                    _ai_win_prob = _ai_meta_labeler.predict_win_prob(consensus_action, _sim_features)
                    if _ai_win_prob is not None:
                        log_msg(f"      🤖 [AI-META] Xác suất thắng thực tế P(win)={_ai_win_prob:.1%}", "trade")
                        # v10.x: AI-META GATE 40% - chỉ loại extreme bad
                        if _ai_win_prob < 0.40:
                            log_msg(f"      ℹ️ [AI-META-VOTE-15%] P(win)={_ai_win_prob:.1%} (chỉ tính 15% vote, không phủ quyết)", "trade")

            # [v20.x FIX] MP-Brain query ĐỘC LẬP với SIM
            _mp_brain_result = None
            if '_mp_brain' in globals() and _mp_brain is not None:
                try:
                    _mp_window = df['close'].values[-60:]
                    # Giữ nguyên toàn bộ kho 500,000 nến lịch sử cho MP-BRAIN 60D
                    _mp_brain_result = _mp_brain.query(_mp_window, consensus_action)
                    if _mp_brain_result.get('ready'):
                        _mp_win = float(_mp_brain_result['win_prob'])
                        _mp_res = {
                            'ready': True,
                            'win_prob': _mp_win,
                            'avg_dist': float(_mp_brain_result.get('avg_dist', 0.0)),
                            'samples': int(_mp_brain_result.get('samples', 0)),
                            'k': 15,
                            'dims': 60,
                        }
                        log_msg(
                            f"      🧬 [MP-60D] win_prob={_mp_win:.1%}, "
                            f"dist={_mp_brain_result['avg_dist']:.2f}, "
                            f"valid={_mp_brain_result.get('valid_neighbors', '?')}, "
                            f"method={_mp_brain_result.get('method', '?')}, "
                            f"samples={_mp_brain_result['samples']:,}",
                            "trade",
                        )
                        # === MP-BRAIN PHỦ QUYẾT CHÍNH (PRIMARY VETO + 4★ EDGE-ZONE OVERRIDE) ===
                        _mp_4star_edge_bypass = (
                            setup_stars >= 4
                            and zone_stars >= 1
                            and pa_effective_count >= 3
                            and isinstance(tick_info, dict)
                            and float(tick_info.get('aligned_push_pips', 0.0) or 0.0) >= 0.20
                            and not tick_info.get('is_fading', False)
                        )
                        _mp_breakout_surge_bypass = (
                            (
                                setup_stars >= 4
                                and "TightBox_BreakRetest" in agreeing_names
                                and float(_ai_win_prob or 0.0) >= 0.56
                                and isinstance(tick_info, dict)
                                and tick_info.get("is_surging")
                                and float(tick_info.get("aligned_push_pips", 0.0) or 0.0) >= 0.40
                            )
                            or (
                                setup_stars >= 3
                                and float(_ai_win_prob or 0.0) >= 0.65
                                and isinstance(tick_info, dict)
                                and float(tick_info.get("aligned_push_pips", 0.0) or 0.0) >= 0.50
                                and float(tick_info.get("close_rejection_pips", 0.0) or 0.0) <= 0.10
                            )
                        )
                        if (_mp_4star_edge_bypass and 0.40 < _mp_win <= 0.45) or _mp_breakout_surge_bypass:
                            log_msg(
                                f"      🛡️ [MP-VETO-BYPASS] Setup 4★ + Chạm biên Zone + {pa_effective_count}PA + Tick mạnh "
                                f"→ miễn trừ phủ quyết MP-BRAIN ({_mp_win:.1%})",
                                "trade",
                            )
                        elif setup_stars >= 4 and float(_ai_win_prob or 0.0) >= 0.80 and isinstance(tick_info, dict) and not tick_info.get('is_fading', False):
                            log_msg(f"      🛡️ [MP-VETO-AI80-BYPASS] Setup 4★ + AI-META={float(_ai_win_prob):.1%} >= 80% → miễn trừ MP-VETO ({_mp_win:.1%})", "trade")
                        # Hội đồng 4 Quyền Phủ Quyết Tương Đương: MP-60D | AI-Meta | Micro-OrderFlow | Market-Instinct (12 nến)
                        _ai_v = float(_ai_win_prob or 0.50)
                        _tk_push_v = float(tick_info.get("aligned_push_pips", 0.0) or 0.0) if isinstance(tick_info, dict) and tick_info.get("available") else 0.0
                        _tk_rej_v = float(tick_info.get("close_rejection_pips", 0.0) or 0.0) if isinstance(tick_info, dict) and tick_info.get("available") else 0.0
                        _m_delta_v = float(_micro_res.get("delta_imb", 0.0) or 0.0) if isinstance(_micro_res, dict) and _micro_res.get("ready") else 0.0
                        _delta_opposes_v = (consensus_action == "put" and _m_delta_v >= 0.25) or (consensus_action == "call" and _m_delta_v <= -0.25)
                        _micro_ok_v = (bool(set(agreeing_names) & {"Micro_Flow", "VWAP_MeanRev", "Tick_Absorption", "Tick8s_Golden"}) or (_tk_push_v >= 0.15 and _tk_rej_v <= 0.08)) and not _delta_opposes_v
                        _micro_bad_v = (_tk_push_v < -0.05 or _tk_rej_v >= 0.15 or _delta_opposes_v) and not _micro_ok_v

                        _inst_obj = scan_context.get("_market_instinct") if isinstance(scan_context, dict) else {}
                        _inst_mode = str((_inst_obj or {}).get("mode") or "BALANCED")
                        _inst_bias = (_inst_obj or {}).get("bias")
                        _inst_ok_v = (_inst_mode in ("BREAKOUT_WAVE", "BOUNCE_ARENA") and _inst_bias == consensus_action)
                        _inst_bad_v = (_inst_mode == "BREAKOUT_WAVE" and _inst_bias in ("call", "put") and _inst_bias != consensus_action)

                        _veto_votes = []
                        _support_votes = []
                        if _mp_win <= 0.42 or (_mp_win <= 0.45 and setup_stars < 3):
                            _veto_votes.append(f"MP-60D({_mp_win:.0%})")
                        elif _mp_win >= 0.53:
                            _support_votes.append(f"MP-60D({_mp_win:.0%})")

                        if _ai_v <= 0.45:
                            _veto_votes.append(f"AI-Meta({_ai_v:.0%})")
                        elif _ai_v >= 0.52:
                            _support_votes.append(f"AI-Meta({_ai_v:.0%})")

                        if _micro_bad_v or (len(_veto_votes) >= 1 and not _micro_ok_v and not _inst_ok_v and _ai_v <= 0.48):
                            _veto_votes.append("Micro-Flow")
                        elif _micro_ok_v:
                            _support_votes.append("Micro-Flow")

                        if _inst_bad_v:
                            _veto_votes.append(f"Instinct({_inst_mode}≠{consensus_action.upper()})")
                        elif _inst_ok_v:
                            _support_votes.append(f"Instinct({_inst_mode})")

                        # Phủ quyết cứng khi MP-60D rơi xuống đáy lịch sử <= 25% mà không có AI-Meta >= 65% cứu
                        _mp_catastrophic = (_mp_win <= 0.25 and _ai_v < 0.65)
                        # Chặn khi phiếu chống >= 2 VÀ nhiều hơn phiếu ủng hộ (hoặc MP-60D thảm họa <= 25%)
                        if _mp_catastrophic or len(_veto_votes) >= 3 or (len(_veto_votes) >= 2 and len(_veto_votes) > len(_support_votes)):
                            _mp_veto_reason = f"Hội đồng 4 Trọng Tài phủ quyết ({len(_veto_votes)} chống [{', '.join(_veto_votes)}] vs {len(_support_votes)} ủng hộ [{', '.join(_support_votes)}])"
                            _emit_gate_event(scan_context, "MP_PRIMARY_VETO", "block", _mp_veto_reason, win_prob=_mp_win)
                            log_msg(f"      ⛔ [4-SUPREME-VETO] {_mp_veto_reason} → skip", "warning")
                            wait_until_next_minute(dashboard, signal_reason=_mp_veto_reason)
                            continue
                        elif _veto_votes:
                            scan_context["_supreme_2of3_pass"] = True
                            log_msg(
                                f"      ⚖️✅ [4-SUPREME-PASS] Hội đồng 4 Trọng Tài thông qua ({len(_support_votes)} ủng hộ [{', '.join(_support_votes)}] ≥ {len(_veto_votes)} chống [{', '.join(_veto_votes)}])!",
                                "trade",
                            )
                    else:
                        log_msg(
                            f"      ⚠️ [MP-60D] not ready: {_mp_brain_result.get('reason', 'unknown')}",
                            "trade",
                        )
                except Exception as _mp_e:
                    log_msg(f"      ⚠️ [MP-60D] error: {type(_mp_e).__name__}: {_mp_e}", "warning")
                    _mp_brain_result = {'ready': False, 'reason': f'error_{type(_mp_e).__name__}'}

            # === UNIFIED 4-BRAIN ENSEMBLE SCORE (v8.13) ===
            _ub_ai  = float(_ai_win_prob) if _ai_win_prob is not None else 0.52
            _ub_mp = float(_mp_res['win_prob']) if isinstance(_mp_res, dict) and _mp_res.get('ready') else 0.52
            _ub_tick_push = float(tick_info.get('aligned_push_pips', 0.0)) if isinstance(tick_info, dict) and tick_info.get('available') else 0.0
            # v12.0-FIX1: TICK score tích hợp velocity + surge + fade
            _ub_tick_score = max(0.35, min(0.75, 0.52 + _ub_tick_push * 0.45))
            try:
                if isinstance(tick_info, dict) and tick_info.get('available'):
                    _ub_tick_vel = float(tick_info.get('velocity_ratio', 1.0) or 1.0)
                    _ub_tick_surge = bool(tick_info.get('is_surging', False))
                    _ub_tick_fade = bool(tick_info.get('is_fading', False))
                    _tick_base = 0.52 + _ub_tick_push * 0.45
                    _ub_tick_rej = float(tick_info.get('close_rejection_pips', 0.0) or 0.0)
                    # Velocity: chỉ phạt khi lực đẩy thực tế yếu (< 0.25p), không phạt các pha đẩy sạch #14/#15
                    if _ub_tick_vel >= 1.25 and _ub_tick_push >= 0.20:
                        _tick_base += 0.07
                    elif _ub_tick_vel < 0.85 and _ub_tick_push < 0.25:
                        _tick_base -= 0.07
                    # Chữ ký vàng từ 11 lệnh WIN: đẩy >= 0.30p + đóng nến sạch (rej <= 0.05p)
                    if _ub_tick_push >= 0.30 and _ub_tick_rej <= 0.05:
                        _tick_base += 0.06
                    if _ub_tick_surge and _ub_tick_rej <= 0.10:
                        _tick_base += 0.05
                    # Trong 11 lệnh WIN hôm nay không có lệnh nào rej > 0.10p -> trừ nặng khi rej >= 0.15p
                    if _ub_tick_rej >= 0.15:
                        _tick_base -= 0.14
                    elif _ub_tick_rej > 0.10:
                        _tick_base -= 0.05
                    # Giật ngang tại chỗ (push ~ 0.00p) -> giữ điểm trung tính
                    if abs(_ub_tick_push) < 0.05:
                        _tick_base = min(_tick_base, 0.48)
                    # Fade penalty (nặng)
                    if _ub_tick_fade:
                        _tick_base -= 0.15
                    _ub_tick_score_v2 = max(0.35, min(0.75, _tick_base))
                    _ub_tick_score = _ub_tick_score_v2
            except Exception:
                pass
            _ub_kb = 0.52

            _ub_ai_has_data  = _ai_win_prob is not None
            _ub_mp_has_data = isinstance(_mp_res, dict) and _mp_res.get('ready')
            _ub_kb_has_data  = False

            if _knowledge_brain is not None and _knowledge_brain.is_ready() and agreeing_names:
                try:
                    _ub_kb, _, _ = _knowledge_brain.score_blended(
                        agreeing_names[0], consensus_action,
                        {'session': session, 'regime': regime, 'zone_stars': zone_stars,
                        'zone_is_edge': zone_is_edge_early, 'trend_m5': trend, 'trend_m15': t15,
                        'sideways': sideways, 'sideways_m15': s15, 'vol_ratio': _vol_ratio, 'pa_count': pa_effective_count}
                    )
                    _ub_kb_has_data = True
                except Exception:
                    pass

            # v9.4 stacking
            if _v94_scorer is not None:
                try:
                    _v94_p_win, _v94_source, _v94_features = _v94_scorer.score(
                        ai=_ub_ai if _ub_ai_has_data else None,
                        sim=_ub_mp if _ub_mp_has_data else None,
                        kb=_ub_kb if _ub_kb_has_data else None,
                        tick=_ub_tick_score,
                        regime=regime, session=session,
                        pattern_name=(agreeing_names[0] if agreeing_names else 'unknown'),
                        setup_stars=setup_stars,
                        n_indep_pa=_count_independent_pa(agreeing_names) if agreeing_names else 0,
                        has_data_mask={'AI': _ub_ai_has_data, 'SIM': _ub_mp_has_data, 'KB': _ub_kb_has_data, 'TICK': True},
                    )
                    _unified_brain_score = _v94_p_win
                    _v94_last_features = _v94_features
                    _v94_last_brain_scores = {'AI': _ub_ai if _ub_ai_has_data else None, 'SIM': _ub_mp if _ub_mp_has_data else None, 'KB': _ub_kb if _ub_kb_has_data else None, 'TICK': _ub_tick_score}
                except Exception as _v94_e:
                    logging.warning(f"[v9.4] error: {_v94_e}")
                    _unified_brain_score = (0.15*_ub_ai + 0.45*_ub_mp + 0.20*float(_ub_kb) + 0.20*_ub_tick_score)
                    _v94_last_features = None
                    _v94_last_brain_scores = None
            else:
                _unified_brain_score = (0.15*_ub_ai + 0.45*_ub_mp + 0.20*float(_ub_kb) + 0.20*_ub_tick_score)
                _v94_last_features = None
                _v94_last_brain_scores = None

            _unified_tier = (
                'HIGH SCORE' if _unified_brain_score >= 0.545
                else ('LOW' if _unified_brain_score < 0.45 else 'NORMAL')
            )

            _brain_opinions = []
            if _ub_ai_has_data:  _brain_opinions.append(('AI',  _ub_ai))
            if _ub_mp_has_data: _brain_opinions.append(('SIM', _ub_mp))
            if _ub_kb_has_data:  _brain_opinions.append(('KB',  _ub_kb))
            _brain_opinions.append(('TICK', _ub_tick_score))
            _bad_count = sum(1 for _, v in _brain_opinions if v < 0.45)

            _day_style, _day_wr = _get_intraday_style_bias()
            _sig_is_rev = any(n in TRUE_REVERSAL_PATTERNS for n in agreeing_names)
            _sig_is_brk = any(n in CONTINUATION_PATTERNS or 'Break' in n for n in agreeing_names)
            if _day_style == "REVERSAL_DAY" and _sig_is_rev:
                _unified_brain_score = min(0.95, _unified_brain_score + 0.035)
                log_msg(f"      🧭 [SMART-ADAPT] Thị trường đang ưu tiên ĐẢO CHIỀU (WR={_day_wr:.0%}) → +3.5% điểm hợp nhất", "trade")
            elif _day_style == "BREAKOUT_DAY" and _sig_is_brk:
                _unified_brain_score = min(0.95, _unified_brain_score + 0.035)
                log_msg(f"      🧭 [SMART-ADAPT] Thị trường đang ưu tiên PHÁ VỠ/TIẾP DIỄN (WR={_day_wr:.0%}) → +3.5% điểm hợp nhất", "trade")

            _r_stance = scan_context.get('_radar_stance') if isinstance(scan_context, dict) else None
            _r_fav = scan_context.get('_radar_fav_dir') if isinstance(scan_context, dict) else None
            _mm_safe = locals().get("_momentum_metrics") or {}
            _c_streak_now = abs(int(_mm_safe.get("cand", 0) or 0))
            _chop_cons = float((((_last_sideways_diag or {}).get("layers") or {}).get("chop") or {}).get("consistency", 1.0) or 1.0)
            if _chop_cons <= 0.40 and setup_stars < 4 and not has_br:
                _chop_blk = f"M1 chạy xen kẽ 1 xanh - 1 đỏ (consistency={_chop_cons:.2f}) + setup {setup_stars}★ < 4★"
                _emit_gate_event(scan_context, "CHOP_1X1D_GUARD", "block", _chop_blk)
                log_msg(f"      ⛔ [CHOP-1X1D-GUARD] {_chop_blk} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=_chop_blk)
                continue
            if _r_stance == "NHIEU_TRUC_60" and (setup_stars < 4 or _c_streak_now >= 3) and not has_br:
                _r_blk = f"Radar [NHIEU_TRUC_60]: giá kẹt quanh trục z60 + setup {setup_stars}★ < 4★"
                _emit_gate_event(scan_context, "RADAR_GUARD", "block", _r_blk)
                log_msg(f"      ⛔ [RADAR-BLOCK] {_r_blk} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=_r_blk)
                continue
            # Khóa 2 phút nhiễu chuyển giao phiên Á -> Âu (06:58 - 07:00 UTC = 13:58 - 14:00 VN)
            _utc_now_hm = (datetime.now(timezone.utc).hour, datetime.now(timezone.utc).minute)
            if _utc_now_hm in ((6, 58), (6, 59), (7, 0)):
                _ses_tr_msg = "Phút chuyển giao phiên Á → Âu (13:58–14:00) → tạm nghỉ tránh quét thanh khoản"
                _emit_gate_event(scan_context, "SESSION_HANDOVER_GUARD", "block", _ses_tr_msg)
                log_msg(f"      ⛔ [SESSION-HANDOVER] {_ses_tr_msg} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=_ses_tr_msg)
                continue

            elif _r_stance == "DAO_CHIEU_BIEN" and _r_fav:
                _has_tick_gold_or_surge = (
                    bool(scan_context.get("_tick8s_golden"))
                    or (isinstance(tick_info, dict) and bool(tick_info.get("is_surging")))
                )
                if "TightBoxBreakout" in agreeing_names and consensus_action != _r_fav and not _has_tick_gold_or_surge:
                    _r_blk = f"Radar [DAO_CHIEU_BIEN]: cấm đánh phá hộp {consensus_action.upper()} đâm vào biên cản khi thiếu Tick Surge"
                    _emit_gate_event(scan_context, "RADAR_BREAKOUT_CLASH", "block", _r_blk)
                    log_msg(f"      ⛔ [RADAR-BREAKOUT-CLASH] {_r_blk} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_r_blk)
                    continue
                if consensus_action == _r_fav:
                    _unified_brain_score = min(0.95, _unified_brain_score + 0.04)
                    log_msg(f"      🔭 [RADAR-BOOST] Thuận thế ĐẢO CHIỀU BIÊN ({_r_fav.upper()}) → +4.0% điểm hợp nhất", "trade")
                elif not has_br and not (isinstance(scan_context.get('_tl_info'), dict) and scan_context['_tl_info'].get('signal') == consensus_action):
                    _r_blk = f"Radar [DAO_CHIEU_BIEN]: cấm đánh đuổi {consensus_action.upper()} sát biên cản (ưu tiên {_r_fav.upper()})"
                    _emit_gate_event(scan_context, "RADAR_GUARD", "block", _r_blk)
                    log_msg(f"      ⛔ [RADAR-BLOCK] {_r_blk} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_r_blk)
                    continue
            elif _r_stance in ("THUAN_SONG_CALL", "THUAN_SONG_PUT") and _r_fav:
                if consensus_action == _r_fav:
                    _unified_brain_score = min(0.95, _unified_brain_score + 0.035)
                    log_msg(f"      🔭 [RADAR-BOOST] Thuận sóng lớn ({_r_fav.upper()}) → +3.5% điểm hợp nhất", "trade")
                elif setup_stars < 4:
                    _unified_brain_score = max(0.20, _unified_brain_score - 0.04)
                    log_msg(f"      🔭 [RADAR-PENALTY] Đánh ngược sóng lớn ({_r_fav.upper()}) → -4.0% điểm hợp nhất", "trade")

            _pb_res = _evaluate_regime_playbook(
                regime, session, agreeing_names,
                scan_context.get('_v5_flow_signal') if isinstance(scan_context, dict) else None
            )
            if _pb_res["has_primary"]:
                _unified_brain_score = min(0.95, _unified_brain_score + 0.025)
                log_msg(f"      📚 [PLAYBOOK:{_pb_res['bucket']}] Vũ khí CHỦ LỰC khớp thị trường → +2.5% điểm hợp nhất", "trade")
            elif _pb_res["only_backup"]:
                _has_surge_bk = isinstance(tick_info, dict) and bool(tick_info.get("is_surging"))
                if not _has_surge_bk and setup_stars < 4 and not globals().get("HIGH_FREQ_M1_MODE", False):
                    _pb_blk = f"Playbook [{_pb_res['bucket']}]: {agreeing_names} đang ở chế độ DỰ PHÒNG (cần 4★ hoặc Tick Surge)"
                    _emit_gate_event(scan_context, "PLAYBOOK_BACKUP_GUARD", "block", _pb_blk)
                    log_msg(f"      ⛔ [PLAYBOOK-BACKUP] {_pb_blk} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_pb_blk)
                    continue
                log_msg(f"      📚 [PLAYBOOK:{_pb_res['bucket']}] Kích hoạt vũ khí DỰ PHÒNG nhờ hội tụ 4★ / Tick Surge", "trade")

            log_msg(
                f"      🧠 [UNIFIED-4BRAIN] Score={_unified_brain_score:.1%} "
                f"(AI={_ub_ai:.0%}{'' if _ub_ai_has_data else '?'}, "
                f"MP={_ub_mp:.0%}{'' if _ub_mp_has_data else '?'}, "
                f"KB={_ub_kb:.0%}{'' if _ub_kb_has_data else '?'}, "
                f"TICK={_ub_tick_score:.0%}) → {_unified_tier} "
                f"[bad={_bad_count}/{len(_brain_opinions)}, setup={setup_stars}★]",
                "trade",
            )
            # Chế độ bắn tỉa biên độ hẹp (ATR 0.60p - 0.94p): Chỉ đánh bật biên BB(20,2) hoặc Tick Surge mạnh
            if isinstance(scan_context, dict) and scan_context.get("_low_atr_sniper_mode") and not globals().get('HIGH_FREQ_M1_MODE', False):
                _c20 = df["close"].astype(float).tail(20)
                _bb_mid = float(_c20.mean())
                _bb_std = float(_c20.std(ddof=0))
                _bb_up = _bb_mid + 2.0 * _bb_std
                _bb_dn = _bb_mid - 2.0 * _bb_std
                _px_c = float(last["close"])
                _px_h = float(last["high"])
                _px_l = float(last["low"])
                _bb_edge_ok = (
                    (consensus_action == "call" and _px_l <= _bb_dn + 0.00002 and (zone_stars >= 1 or zone_is_edge_early))
                    or (consensus_action == "put" and _px_h >= _bb_up - 0.00002 and (zone_stars >= 1 or zone_is_edge_early))
                )
                _tick_sniper_ok = (
                    isinstance(tick_info, dict)
                    and tick_info.get("available")
                    and (
                        (bool(tick_info.get("is_surging")) and float(tick_info.get("aligned_push_pips", 0.0) or 0.0) >= 0.30)
                        or (float(tick_info.get("velocity_ratio", 0.0) or 0.0) >= 1.25 and float(tick_info.get("aligned_push_pips", 0.0) or 0.0) >= 0.25)
                    )
                )
                _asia_ch_ok = (scan_context.get("_asia_channel_hit") == consensus_action) or bool(scan_context.get("_tick8s_golden"))
                _tb_ai_sniper_ok = (
                    setup_stars >= 4
                    and ("TightBoxBreakout" in agreeing_names or (isinstance(scan_context.get("_tl_info"), dict) and str(scan_context["_tl_info"].get("event", "")).startswith("TL_BREAK_")))
                    and float(_ai_win_prob or 0.0) >= 0.65
                    and isinstance(tick_info, dict)
                    and float(tick_info.get("aligned_push_pips", 0.0) or 0.0) >= 0.10
                    and float(tick_info.get("close_rejection_pips", 0.0) or 0.0) <= 0.05
                )
                _min_4b_snp = 0.52 if (_bb_edge_ok or _asia_ch_ok) else (0.55 if _tb_ai_sniper_ok else 0.56)
                _quad_brain_consensus_ok = (
                    _unified_brain_score >= 0.62
                    and _bad_count == 0
                    and _ub_mp >= 0.52
                    and _ub_ai >= 0.60
                    and setup_stars >= 3
                )
                if not (_bb_edge_ok or _tick_sniper_ok or _asia_ch_ok or _tb_ai_sniper_ok or _quad_brain_consensus_ok) or _unified_brain_score < _min_4b_snp:
                    _snp_msg = f"Biên hẹp (ATR={atr_params['atr_pips']}p): chưa chạm mép BB(20,2)+Cản hoặc thiếu Tick Surge (4B={_unified_brain_score:.1%})"
                    _emit_gate_event(scan_context, "LOW_ATR_SNIPER", "block", _snp_msg)
                    log_msg(f"      ⛔ [LOW-ATR-SNIPER] {_snp_msg} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_snp_msg)
                    continue
                scan_context["_force_2m_expiry"] = True
                log_msg(f"      🎯 [LOW-ATR-SNIPER] Kích hoạt bắt biên hẹp (BB_edge={_bb_edge_ok}, TickSurge={_tick_sniper_ok}, 4B={_unified_brain_score:.1%}) -> Expiry 2m", "trade")

            # v10.1 KB-TRAP-SHIELD: Chặn bối cảnh có xác suất thắng lịch sử KB < 43%
            if _ub_kb_has_data and float(_ub_kb) < 0.43 and not has_br:
                log_msg(f"      ⛔ [KB-TRAP-SHIELD] Xác suất KB quá thấp ({_ub_kb:.1%} < 43%) → chặn bẫy thua", "warning")
                _emit_gate_event(scan_context, "KB_TRAP_SHIELD", "block", f"KB={_ub_kb:.1%} < 43%")
                wait_until_next_minute(dashboard)
                continue


            # _fix_v92_cosmetic

            _block_reason = None
            if _bad_count >= 3 and _unified_brain_score < 0.47:
                _block_reason = f"{_bad_count}/{len(_brain_opinions)} brains < 45% + aggregate {_unified_brain_score:.1%}"
            elif _unified_brain_score < 0.42 and setup_stars < 4 and _bad_count >= 2:
                _block_reason = f"aggregate {_unified_brain_score:.1%} < 42% + setup {setup_stars}★ < 4 + {_bad_count} brains bi quan"
            elif _unified_brain_score < 0.42 and setup_stars >= 4 and _bad_count >= 3:
                _block_reason = f"aggregate {_unified_brain_score:.1%} < 42% + setup 4★ + {_bad_count} brains bi quan"

            if _block_reason:
                log_msg(f"      ⛔ [UNIFIED-LOW] {_block_reason} → skip", "warning")
                _emit_gate_event(scan_context, "UNIFIED_BRAIN", "block", _block_reason)
                wait_until_next_minute(dashboard)
                continue

            _emit_gate_event(
                scan_context, "UNIFIED_BRAIN", "pass",
                f"aggregate={_unified_brain_score:.1%}, bad={_bad_count}/{len(_brain_opinions)}, stars={setup_stars}",
            )

            _atr_pips_now = _atr_for_quality / PIP_SIZE
            s_adj = session_threshold_adjust(session)
            th_f1 = max(1, MIN_STARS_FOR_OPPOSITE_M5 + s_adj)
            th_f3 = max(1, MIN_STARS_FOR_WEAK_PA + s_adj)
            th_f4 = max(1, MIN_STARS_FOR_M5_M15_CONFLICT + s_adj)
            th_f5 = max(1, MIN_STARS_FOR_NO_ZONE_CONFLUENCE + s_adj)
            th_f6 = max(1, MIN_STARS_FOR_SIDEWAYS + s_adj)

            if _meta_brain is not None:
                _utc_hour = datetime.now(timezone.utc).hour
                adapt = _meta_brain.get_adaptive_context(
                    current_hour=_utc_hour,
                    regime=regime,
                    regime_conf=_reg_conf,
                    atr_pips=_atr_pips_now,
                )
                adapt['min_rr_edge'] = atr_params['min_rr_edge_pips']

                # v8.7.R8 FIX: respect user's KB_SOFT_VETO_THRESHOLD (was ignored)
                _user_thr = KB_SOFT_VETO_THRESHOLD + KB_VETO_MARGIN
                adapt['kb_veto_thr'] = min(adapt['kb_veto_thr'], _user_thr)
                log_msg(
                    f"      🧬 [ADAPT] F1={th_f1}★ F5={th_f5}★ | "
                    f"KB_thr={adapt['kb_veto_thr']:.3f} "
                    f"(user cap {_user_thr:.3f}) | "
                    f"RR_min={adapt['min_rr_edge']}p ({adapt['reason']})",
                    "trade",
                )
            else:
                adapt = {
                    'kb_veto_thr': KB_SOFT_VETO_THRESHOLD,
                    'min_rr_edge': atr_params['min_rr_edge_pips'],
                }
                _emit_gate_event(
                    scan_context,
                    "META_REGIME",
                    "pass",
                    "adaptive meta-regime filter unavailable",
                    evaluated=False,
                )

            # === v8.7.R2: ATR-Norm effective thresholds ===
            effective_min_opposite_m5 = th_f1
            effective_min_m15_high = M15_HIGH_SEVERITY_STARS_REQUIRED

            if ENABLE_ATR_NORMALIZED_CONFLUENCE:
                if m1_strength > ATR_NORM_VERY_STRONG_THRESHOLD:
                    effective_min_opposite_m5 = max(2, th_f1 - 1)
                    effective_min_m15_high = max(
                        3, M15_HIGH_SEVERITY_STARS_REQUIRED - 2
                    )
                    log_msg(
                        f"      🚀 [ATR-NORM] M1 very strong "
                        f"({m1_strength:.1f} ATR) → "
                        f"relax F1={effective_min_opposite_m5}★ "
                        f"M15={effective_min_m15_high}★",
                        "trade"
                    )
                elif m1_strength > ATR_NORM_STRONG_THRESHOLD:
                    effective_min_opposite_m5 = max(2, th_f1 - 1)
                    if m15_strength < 1.0:
                        effective_min_m15_high = max(
                            4, M15_HIGH_SEVERITY_STARS_REQUIRED - 1
                        )
                    log_msg(
                        f"      ✅ [ATR-NORM] M1 strong "
                        f"({m1_strength:.1f} ATR) → "
                        f"relax F1={effective_min_opposite_m5}★",
                        "trade"
                    )
                elif (
                    m1_strength > 1.0
                    and m5_strength < ATR_NORM_WEAK_THRESHOLD
                ):
                    effective_min_opposite_m5 = max(2, th_f1 - 1)
                    log_msg(
                        f"      ℹ️ [ATR-NORM] M1 average + M5 noise → "
                        f"relax F1={effective_min_opposite_m5}★",
                        "trade"
                    )

            if ENABLE_EXHAUSTION_REVERSAL and m15_extended and m5_compressed:
                effective_min_m15_high = min(
                    effective_min_m15_high, M15_HIGH_RELAXED_STARS
                )
                log_msg(
                    f"      🎯 [EXHAUSTION-REVERSAL] relax M15-HIGH → "
                    f"{effective_min_m15_high}★",
                    "trade"
                )

            override_applied_reasons = []
            filter_reasons = []
            if m5_opposite and setup_stars < effective_min_opposite_m5:
                if override:
                    override_applied_reasons.append(f"F1({setup_stars}*<{effective_min_opposite_m5}*)")
                    log_msg(f"      ✅ [F1-OVERRIDE] ({override_reason})", "trade")
                else:
                    _relaxed = (
                        " (relaxed)"
                        if effective_min_opposite_m5 < th_f1
                        else ""
                    )
                    filter_reasons.append(
                        f"[F1] opposing M5 + {setup_stars}* < "
                        f"{effective_min_opposite_m5}*{_relaxed}"
                    )

            if m5_m15_conflict and setup_stars < th_f4:
                if override:
                    override_applied_reasons.append(f"F4({setup_stars}*<{th_f4}*)")
                    log_msg(f"      ✅ [F4-OVERRIDE] ({override_reason})", "trade")
                else:
                    filter_reasons.append(f"[F4] M5/M15 conflict + {setup_stars}* < {th_f4}*")

            if weak_only_pa and setup_stars < th_f3 and not f3_weak_pa_exception:
                if override:
                    override_applied_reasons.append(f"F3({setup_stars}*<{th_f3}*)")
                    log_msg(f"      ✅ [F3-OVERRIDE] ({override_reason})", "trade")
                else:
                    filter_reasons.append(f"[F3] weak PA + {setup_stars}* < {th_f3}*")

            _f5_trend_candle_bypass = (no_zone_confirmation and setup_stars < th_f5 and not override and m5_same_direction and candle_score_res is not None and candle_score_res.get("score", 0) >= 7.0 and pa_effective_count >= 2 and not m5_m15_conflict)
            if _f5_trend_candle_bypass:
                log_msg(f"F5-BYPASS: {candle_score_res['score']:.2f}", "trade")
            if no_zone_confirmation and setup_stars < th_f5 and not _f5_trend_candle_bypass:
                if override:
                    override_applied_reasons.append(f"F5({setup_stars}*<{th_f5}*)")
                    log_msg(f"      ✅ [F5-OVERRIDE] ({override_reason})", "trade")
                else:
                    filter_reasons.append(f"[F5] no zone + {setup_stars}* < {th_f5}*")

            if sideways and setup_stars < th_f6:
                if override:
                    override_applied_reasons.append(f"F6({setup_stars}*<{th_f6}*)")
                    log_msg(f"      ✅ [F6-OVERRIDE] ({override_reason})", "trade")
                else:
                    filter_reasons.append(f"[F6] SIDEWAYS + {setup_stars}* < {th_f6}*")

            if filter_reasons:
                _emit_gate_event(
                    scan_context,
                    "FIVE_FILTER",
                    "block",
                    " | ".join(filter_reasons),
                )
                log_msg(f"      ⛔ 5-FILTER BLOCK: {' | '.join(filter_reasons)}", "warning")
                wait_until_next_minute(dashboard)
                continue
            # v8.14 COMBO-BLACKLIST gate
            _combo_blocked, _combo_wr, _combo_n = _v814_combo_gate_check(
                agreeing_names, consensus_action,
                {'regime': regime, 'session': session, 'zone_stars': zone_stars},
            )
            if _combo_blocked:
                log_msg(
                    f"      ⛔ [COMBO-BLACKLIST] {'+'.join(agreeing_names)} "
                    f"WR={_combo_wr:.1%} n={_combo_n} <40% → skip",
                    "warning",
                )
                wait_until_next_minute(dashboard)
                continue
            _used_override_in_5f = bool(override and override_applied_reasons)
            _emit_gate_event(
                scan_context,
            "FIVE_FILTER",
            "pass",
            (
                f"filter override ({override_reason}) bypassed "
            f"{', '.join(override_applied_reasons)}"
            if _used_override_in_5f
                else "all applicable F1-F6 checks passed"
                ),
                override_used=_used_override_in_5f,
                override_reason=override_reason if _used_override_in_5f else None,
                )
            log_msg(
                f"      ✅ 5-FILTER PASS (setup {setup_stars}*)"
                + (f" [VIA OVERRIDE: {override_reason}]" if _used_override_in_5f else ""),
                "trade" if _used_override_in_5f else "info",
                )
            # Sửa M15 severity check (trong main loop):
            if ENABLE_M15_SEVERITY_BLOCK and ENABLE_M15_TREND:
                severity = _get_m15_severity(trend, sideways, t15, s15, consensus_action)
                if severity == 'high':
                    required = 3 if (has_br or (_unified_brain_score >= 0.56 and _bad_count == 0)) else effective_min_m15_high
                    if scan_context.get("_radar_stance") == f"THUAN_SONG_{consensus_action.upper()}" and _unified_brain_score >= 0.58:
                        required = min(required, 3)
                    soft_override = _should_soft_override_m15_high(
                        setup_stars, required, _reg_conf
                    )
                    _m1_flip_confirm = _get_m1_flip_override(
                        market_structure, consensus_action
                    )
                    if _m1_flip_confirm and setup_stars >= 3:
                        log_msg(
                            f"      ✅ [M15-HIGH-M1-FLIP] M1 BOS_RETEST confirms "
                            f"{consensus_action.upper()} (setup {setup_stars}★) → allow",
                            "trade",
                        )
                        soft_override = True
                    # v8.13: TICK surge bypass for M15-HIGH
                    _tick_surge_override = (
                        'tick_info' in locals()
                        and isinstance(tick_info, dict)
                        and (tick_info.get('surge', False) or bool(scan_context.get('_tick8s_golden')))
                        and abs(float(tick_info.get('aligned_push_pips', 0) or 0)) >= 0.30
                        and '_unified_brain_score' in locals()
                        and _unified_brain_score >= 0.55
                        and _bad_count == 0
                    )
                    if _tick_surge_override and setup_stars < required:
                        log_msg(
                            f"      ✅ [M15-HIGH-TICK-SURGE] setup {setup_stars}★ + "
                            f"TICK surge={float(tick_info.get('aligned_push_pips', 0) or 0):.2f}p + "
                            f"UNIFIED={_unified_brain_score:.1%} → allow",
                            "trade",
                        )
                        soft_override = True

                    if not soft_override and setup_stars >= 3 and ((_ub_kb_has_data and float(_ub_kb) >= 0.63 and _unified_brain_score >= 0.57) or (_unified_brain_score >= 0.60 and _bad_count == 0)):
                        soft_override = True
                        log_msg(f"      🧠 [M15-HIGH-KB-PASS] KB={_ub_kb:.0%} + 4-Brain={_unified_brain_score:.0%} (setup {setup_stars}★) → allow", "trade")
                    if setup_stars < required and not soft_override:
                        log_msg(
                            f"      ⛔ [M15-HIGH] M15={_trend_str(t15, s15)} "
                            f"counter {consensus_action.upper()}, setup "
                            f"{setup_stars}* < {required}* → skip",
                            "warning")
                        wait_until_next_minute(dashboard)
                        continue
                    elif soft_override and not _m1_flip_confirm:
                        log_msg(
                            f"      ✅ [M15-HIGH-SOFT] {setup_stars}★ + M15 conf "
                            f"{_reg_conf:.2f} < "
                            f"{M15_HIGH_SOFT_OVERRIDE_MAX_CONFIDENCE:.2f} "
                            "→ allow",
                            "trade",
                        )
                else:
                    m5_m15_confluent = (trend == t15 and trend != 0 and not sideways)
                    strong_setup = (has_br or setup_stars >= 3
                                    or (zone_stars >= 1 and setup_stars >= 2))
                    if not m5_m15_confluent and not strong_setup:
                        _emit_gate_event(
                            scan_context,
                            "M15_SEVERITY",
                            "block",
                            f"M5/M15 disagree and setup {setup_stars} is weak",
                        )
                        log_msg(f"      ⛔ M5/M15 disagree + weak setup {setup_stars}*", "warning")
                        wait_until_next_minute(dashboard)
                        continue
            elif ENABLE_M5_M15_CONFLUENCE and ENABLE_M15_TREND:
                m5_m15_confluent = (trend == t15 and trend != 0 and not sideways)
                strong_setup = (has_br or setup_stars >= 3
                                 or (zone_stars >= 1 and setup_stars >= 2))
                if not m5_m15_confluent and not strong_setup:
                    _emit_gate_event(
                        scan_context,
                        "M15_SEVERITY",
                        "block",
                        "M5/M15 disagree and setup is weak",
                    )
                    log_msg(f"      ⛔ M5/M15 disagree + weak setup", "warning")
                    wait_until_next_minute(dashboard)
                    continue
            if ENABLE_M15_SEVERITY_BLOCK and ENABLE_M15_TREND:
                _emit_gate_event(
                    scan_context,
                    "M15_SEVERITY",
                    "pass",
                    "M15 severity/confluence requirements satisfied",
                )
            elif ENABLE_M5_M15_CONFLUENCE and ENABLE_M15_TREND:
                _emit_gate_event(
                    scan_context,
                    "M15_SEVERITY",
                    "pass",
                    "M5/M15 confluence requirements satisfied",
                )
            else:
                _emit_gate_event(
                    scan_context,
                    "M15_SEVERITY",
                    "pass",
                    "M15 severity and confluence checks are disabled",
                    evaluated=False,
                )
            session_block = get_session_block_reason(
                session, regime, zone_stars, setup_stars,
                agreeing_names, pa_effective_count)
            if session_block:
                _emit_gate_event(
                    scan_context,
                    "SESSION",
                    "block",
                    session_block,
                )
                log_msg(f"      ⛔ {session_block}", "warning")
                wait_until_next_minute(dashboard)
                continue
            _emit_gate_event(
                scan_context,
                "SESSION",
                "pass",
                f"session {session} permits this setup",
            )
            log_msg(f"      ✅ Session OK ({session})")

            # === v8.7.R5: middle R:R phụ thuộc edge support ===
            _mid_has_edge = _check_middle_edge_support(
                zone_mgr, float(last["close"]), consensus_action, tol_pips=2.0
            )
            _rr_middle_final = compute_middle_rr_threshold(
                atr_params["atr_pips"], _mid_has_edge
            )
            # === v8.7.R11: TURBO 60s R:R adjustment ===
            _rr_middle_final_orig = _rr_middle_final  # backup để log
            _rr_edge_final = atr_params['min_rr_edge_pips']
            if OPTION_TYPE == "TURBO" and TRADE_EXPIRY_SECONDS <= 60:
                _atr_for_rr = float(atr_params['atr_pips'])
                _rr_edge_final = max(0.55 if session in ('ASIA', 'LATE_NY') else 0.75, _atr_for_rr * 0.5)
                _rr_middle_final = max(0.85 if session in ('ASIA', 'LATE_NY') else 1.10, _atr_for_rr * 0.7)
                log_msg(
                    f"      🎯 [v8.7.R11 TURBO-RR] ATR={_atr_for_rr:.2f}p → "
                    f"edge={_rr_edge_final:.2f}p middle={_rr_middle_final:.2f}p "
                    f"(was edge={atr_params['min_rr_edge_pips']:.2f}p "
                    f"middle={_rr_middle_final_orig:.2f}p)",
                    "trade",
                )

            log_msg(
                "      Middle R:R: ATR=%.2f edge_support=%s -> %sp" % (
                    atr_params["atr_pips"], _mid_has_edge, _rr_middle_final),
                "trade",
            )
            opp_zone = _find_rr_target_with_fallback(
                zone_mgr,
                zone_mgr_m15,
                float(last['close']),
                consensus_action,
                rr_edge_min=_rr_edge_final,
                rr_middle_min=_rr_middle_final,
            )
            if opp_zone is not None:
                if len(opp_zone) == 5:
                    opp_lbl, opp_val, opp_dist, opp_is_edge, opp_src = opp_zone
                elif len(opp_zone) == 4:
                    opp_lbl, opp_val, opp_dist, opp_is_edge = opp_zone
                    opp_src = 'M1'
                else:
                    log_msg(
                        f"      ⛔ [R:R] Bad opp_zone shape: {opp_zone}",
                        "warning",
                    )
                    wait_until_next_minute(dashboard)
                    continue

                # v8.7.R11: use the same edge/middle thresholds passed to target finder.
                min_rr_req = _rr_edge_final if opp_is_edge else _rr_middle_final

                _rr_relax_applied = False
                if (
                    opp_dist < min_rr_req
                    and setup_stars >= 3
                    and zone_stars >= 1
                ):
                    _relaxed = min_rr_req * RR_RELAX_FACTOR
                    if opp_dist >= _relaxed:
                        _rr_relax_applied = True
                        log_msg(
                            f"      ⚠️ [R:R-RELAX] {opp_dist:.1f}p ≥ "
                            f"{RR_RELAX_FACTOR:.0%} of {min_rr_req:.1f}p "
                            f"— setup {setup_stars}★+zone{zone_stars}★ → allow",
                            "trade",
                        )

                if opp_dist < min_rr_req and not _rr_relax_applied:
                    reason = (
                        f"opposite zone {opp_lbl} at {opp_dist:.2f}p; "
                        f"minimum required is {min_rr_req:.2f}p"
                    )
                    _emit_gate_event(
                        scan_context, "RISK_REWARD", "block", reason
                    )
                    log_msg(f"      ⛔ [R:R] {reason} → skip", "warning")
                    wait_until_next_minute(dashboard)
                    continue
                _emit_gate_event(
                    scan_context,
                    "RISK_REWARD",
                    "pass",
                    (
                        f"opposite zone {opp_lbl} at {opp_dist:.1f}p"
                        + (
                            " using quality relaxation"
                            if _rr_relax_applied
                            else ""
                        )
                    ),
                )
            _emit_gate_event(
                scan_context,
                "CONTRA_M5_BREAKOUT",
                "pass",
                "M5 zone breakout direction matches action or no breakout",
            )

            _fm5_ok, _fm5_reason = _analyze_forming_m5_and_z_cross(df, zone, consensus_action, PIP_SIZE)
            if not _fm5_ok and not has_br:
                _emit_gate_event(scan_context, "FORMING_M5_ZONE", "block", _fm5_reason)
                log_msg(f"      ⛔ [FORMING-M5-GUARD] {_fm5_reason} → skip", "warning")
                wait_until_next_minute(dashboard)
                continue
            elif not _fm5_ok and has_br and isinstance(tick_info, dict) and float(tick_info.get("aligned_push_pips", 0.0) or 0.0) >= 0.25 and "chớm" not in _fm5_reason:
                log_msg(f"      ⚠️ [FORMING-M5-BYPASS] {_fm5_reason} (được BreakRetest + Tick >= 0.25p mở khóa)", "trade")
            elif not _fm5_ok:
                _emit_gate_event(scan_context, "FORMING_M5_ZONE", "block", _fm5_reason)
                log_msg(f"      ⛔ [FORMING-M5-GUARD] {_fm5_reason} (Tick yếu, không miễn trừ) → skip", "warning")
                wait_until_next_minute(dashboard)
                continue
            else:
                log_msg(f"      ✅ [FORMING-M5-GUARD] {_fm5_reason}", "trade")

            # Chốt chặn tường cản: Trong Sideways, cấm đánh CALL ngay sát trần z30 (hoặc PUT sát sàn z90) khi chưa vượt hẳn >= 0.4p
            _hit_edge_wall = False
            if sideways and not has_br and not bool(scan_context.get('_tick8s_golden')):
                _px_wall = float(last["close"])
                for _w_lbl, _w_lt, _w_val in (zone.get("touched_zones") or []):
                    _wv = float(_w_val)
                    _wl = str(_w_lbl).lower()
                    if consensus_action == "call" and "z30" in _wl and (_px_wall - _wv) < 0.4 * PIP_SIZE:
                        _w_msg = f"Sideways: giá ({_px_wall:.5f}) chưa vượt trần kháng cự {_w_lbl} ({_wv:.5f}) đủ 0.4p → chặn CALL đâm tường"
                        _emit_gate_event(scan_context, "EDGE_WALL_GUARD", "block", _w_msg)
                        log_msg(f"      ⛔ [EDGE-WALL-GUARD] {_w_msg} → skip", "warning")
                        wait_until_next_minute(dashboard, signal_reason=_w_msg)
                        _hit_edge_wall = True
                        break
                    elif consensus_action == "put" and "z90" in _wl and (_wv - _px_wall) < 0.4 * PIP_SIZE:
                        _w_msg = f"Sideways: giá ({_px_wall:.5f}) chưa thủng sàn hỗ trợ {_w_lbl} ({_wv:.5f}) đủ 0.4p → chặn PUT đâm tường"
                        _emit_gate_event(scan_context, "EDGE_WALL_GUARD", "block", _w_msg)
                        log_msg(f"      ⛔ [EDGE-WALL-GUARD] {_w_msg} → skip", "warning")
                        wait_until_next_minute(dashboard, signal_reason=_w_msg)
                        _hit_edge_wall = True
                        break

            if _hit_edge_wall:
                continue

            _ema20_bs = float(df["close"].ewm(span=20, adjust=False).mean().iloc[-1])
            _bs_ok, _bs_type, _bs_msg = _evaluate_mid_channel_blindspots(
                price=float(last["close"]),
                action=consensus_action,
                zone_mgr_obj=zone_mgr,
                ema20_val=_ema20_bs,
                tick_info_obj=tick_info if isinstance(tick_info, dict) else None,
                micro_res_obj=_micro_res if isinstance(_micro_res, dict) else None,
                has_break_retest=has_br,
                pip_size=PIP_SIZE,
            )
            if not _bs_ok:
                _emit_gate_event(scan_context, _bs_type, "block", _bs_msg)
                log_msg(f"      ⛔ [{_bs_type}] {_bs_msg} → skip", "warning")
                wait_until_next_minute(dashboard, signal_reason=_bs_msg)
                continue
            elif _bs_msg:
                if _bs_type in ("Z45_BOUNCE", "Z45_BREAK", "Z75_BOUNCE", "Z75_BREAK") and setup_stars < 4:
                    setup_stars += 1
                    setup_reason += f" + [{_bs_type} +1★]"
                    scan_context["stars"] = setup_stars
                log_msg(f"      🧭 [{_bs_type}-PASS] {_bs_msg}", "trade")

            if not check_zone_state_conflict(zone, consensus_action):
                state = str(zone.get('state', 'IDLE'))
                _emit_gate_event(
                    scan_context,
                    "ZONE_STATE_CONFLICT",
                    "block",
                    f"zone state={state} conflicts with action={consensus_action.upper()}",
                )
                log_msg(
                    f"      [BLOCK] [ZONE-STATE] {state} vs action "
                    f"{consensus_action.upper()} -> skip",
                    "warning"
                )
                wait_until_next_minute(dashboard)
                continue
            _emit_gate_event(
                scan_context,
                "ZONE_STATE_CONFLICT",
                "pass",
                "zone state aligns with action",
            )

            _wk_ok, _wk_heavy, _wk_msg = _detect_two_sided_wick_turbulence(
                df_m1=df,
                action=consensus_action,
                atr_pips=float(atr_params.get("atr_pips", 1.0) or 1.0),
                zone_is_edge=zone_is_edge_early,
                setup_stars=setup_stars,
                tick_info_obj=tick_info if isinstance(tick_info, dict) else None,
                pip_size=PIP_SIZE,
            )
            if not _wk_ok:
                _emit_gate_event(scan_context, "WICK_TURBULENCE_GUARD", "block", _wk_msg)
                log_msg(f"      🕯️⛔ [WICK-TURBULENCE-GUARD] {_wk_msg}", "warning")
                wait_until_next_minute(dashboard, signal_reason=_wk_msg)
                continue
            elif _wk_msg:
                log_msg(f"      🕯️✅ [WICK-TURBULENCE-PASS] {_wk_msg}", "trade")

            if has_mau_M:
                if not check_atr(df, last.to_dict(), max_ratio=2.5):
                    _emit_gate_event(
                        scan_context,
                        "ATR_QUALITY",
                        "block",
                        "M-Pattern candle ATR ratio exceeds 2.5",
                    )
                    try:
                        _r = float(last['high'] - last['low']) / PIP_SIZE
                        _b = abs(float(last['close']) - float(last['open'])) / PIP_SIZE
                        log_msg(f"      ATR reject M-Pattern | range={_r:.1f}pip body={_b:.1f}pip", "warning")
                    except Exception:
                        log_msg("      ATR reject M-Pattern", "warning")
                    wait_until_next_minute(dashboard)
                    continue
                _emit_gate_event(
                    scan_context,
                    "ATR_QUALITY",
                    "pass",
                    "M-Pattern candle ATR ratio is within range",
                )
            else:
                _max_atr_r = 3.0 if (isinstance(scan_context, dict) and (scan_context.get("_low_atr_sniper_mode") or "TightBoxBreakout" in agreeing_names)) else 2.2
                if not check_atr(df, last.to_dict(), max_ratio=_max_atr_r):
                    _emit_gate_event(
                        scan_context,
                        "ATR_QUALITY",
                        "block",
                        f"candle ATR ratio exceeds {_max_atr_r:.1f}",
                    )
                    try:
                        _r = float(last['high'] - last['low']) / PIP_SIZE
                        _b = abs(float(last['close']) - float(last['open'])) / PIP_SIZE
                        log_msg(f"      ATR reject | range={_r:.1f}pip body={_b:.1f}pip", "warning")
                    except Exception:
                        log_msg("      ATR reject", "warning")
                    wait_until_next_minute(dashboard)
                    continue
                _emit_gate_event(
                    scan_context,
                    "ATR_QUALITY",
                    "pass",
                    "candle ATR ratio is within the allowed range",
                )

            if has_mau_M:
                if not check_ema(df, last.to_dict(), consensus_action):
                    _emit_gate_event(
                        scan_context,
                        "EMA_TREND",
                        "block",
                        "M-Pattern opposes EMA50",
                    )
                    log_msg("      M-Pattern opposes EMA50")
                    wait_until_next_minute(dashboard)
                    continue
                _emit_gate_event(
                    scan_context,
                    "EMA_TREND",
                    "pass",
                    "M-Pattern is aligned with EMA50",
                )
                if not check_m5_trend(df_m5, consensus_action):
                    _emit_gate_event(
                        scan_context,
                        "M5_TREND",
                        "block",
                        "M-Pattern opposes M5 trend",
                    )
                    log_msg("      M-Pattern opposes M5 trend")
                    wait_until_next_minute(dashboard)
                    continue
                _emit_gate_event(
                    scan_context,
                    "M5_TREND",
                    "pass",
                    "M-Pattern is aligned with M5 trend",
                )
            else:
                _emit_gate_event(
                    scan_context,
                    "EMA_TREND",
                    "pass",
                    "EMA alignment gate only applies to M-Pattern",
                    evaluated=False,
                )
                _emit_gate_event(
                    scan_context,
                    "M5_TREND",
                    "pass",
                    "M5 trend gate only applies to M-Pattern",
                    evaluated=False,
                )

            volume_passed, volume_reason = _evaluate_f2_volume(
                df,
                session,
                setup_stars,
                zone_stars,
                agreeing_names,
                has_br,
                min_ratio_default=cfg369.MinVolumeRatio,
                tick_surge_bypass=_bypass_f2_volume_by_tick_surge,
            )
            if not volume_passed and setup_stars >= 3 and _ub_kb_has_data and float(_ub_kb) >= 0.615 and _unified_brain_score >= 0.555:
                volume_passed = True
                volume_reason = f"KB-backed bypass (KB={_ub_kb:.0%}, 4B={_unified_brain_score:.0%})"
            _emit_gate_event(
                scan_context,
                "F2_VOLUME",
                "pass" if volume_passed else "block",
                volume_reason,
            )
            if not volume_passed and (globals().get("HIGH_FREQ_M1_MODE", False) or (_unified_brain_score >= 0.58 and _bad_count == 0)):
                volume_passed = True
                volume_reason = f"HFC-M1 / High-4B ({_unified_brain_score:.0%}) bypass tick-volume"
            if not volume_passed:
                log_msg(f"      ⛔ [F2] {volume_reason}", "warning")
                wait_until_next_minute(dashboard)
                continue
            log_msg(f"      ✅ [F2] {volume_reason}")


            _momentum_metrics = None
            momentum_metrics_for_journal = None
            if ENABLE_MOMENTUM_FILTER and _HAS_MOMENTUM:
                try:
                    with _phase("momentum"):
                        mom_cfg = get_adaptive_momentum_cfg(regime, _vol_ratio)
                        _m15_struct_raw = market_structure.get("M15", {}).get("structure", None)
                        if _m15_struct_raw in ('BULLISH', 'BEARISH'):
                            m15_struct_for_mom = _m15_struct_raw
                        else:
                            m15_struct_for_mom = None
                        momentum_result = detect_overextended(
                            df, consensus_action,
                            trend_m5=trend,
                            sideways=sideways,
                            has_br=has_br,
                            setup_stars=setup_stars,
                            m15_structure=m15_struct_for_mom,
                            regime_ctx=regime,
                            cfg_override=mom_cfg,
                        )
                        momentum_metrics_for_journal = momentum_result.get("metrics")
                        _momentum_metrics = momentum_metrics_for_journal
                        log_msg(f"      📊 Momentum: {format_metrics(momentum_result['metrics'])}", "trade")

                    _c_rng_pre = max(float(last["high"]) - float(last["low"]), 1e-9)
                    _opp_wick_pre = (
                        (float(last["high"]) - max(float(last["open"]), float(last["close"]))) / _c_rng_pre
                        if consensus_action == "call"
                        else (min(float(last["open"]), float(last["close"])) - float(last["low"])) / _c_rng_pre
                    )
                    _has_rej_pre = bool(
                        (isinstance(tick_info, dict) and tick_info.get("is_fading"))
                        or _opp_wick_pre >= 0.35
                    )
                    _supreme_conviction = (
                        bool(scan_context.get("_tick8s_golden"))
                        and _unified_brain_score >= 0.58
                        and _bad_count <= 1
                        and not _has_rej_pre
                        and (
                            (_instinct.get("mode") == "BREAKOUT_WAVE" and _instinct.get("bias") == consensus_action)
                            or (_instinct.get("mode") == "BOUNCE_ARENA" and _instinct.get("bias") == consensus_action)
                            or setup_stars >= 4
                        )
                    )
                    if momentum_result.get('block') and _supreme_conviction:
                        log_msg(f"      🧠⚡ [INSTINCT-OVERRIDE] Thị trường [{_instinct.get('mode')}] + TICK-8S-GOLDEN (4B={_unified_brain_score:.1%}) → vượt chặn cứng nhắc của MOMENTUM ({momentum_result.get('reason')})", "trade")
                    elif momentum_result.get('block'):
                        _mm = momentum_result.get('metrics') or {}
                        _pos_v = float(_mm.get('pos', 0.5))
                        _stoch_v = float(_mm.get('stoch', 50.0))
                        _c_rng_m = max(float(last['high']) - float(last['low']), 1e-9)
                        _opp_wick_ratio = (
                            (float(last['high']) - max(float(last['open']), float(last['close']))) / _c_rng_m
                            if consensus_action == 'call'
                            else (min(float(last['open']), float(last['close'])) - float(last['low'])) / _c_rng_m
                        )
                        _has_rejection_sign = bool(
                            (isinstance(tick_info, dict) and tick_info.get('is_fading'))
                            or _opp_wick_ratio >= 0.35
                        )
                        _extreme_pos = (_pos_v >= 0.98 or _pos_v <= 0.02)
                        _extreme_stoch = (_stoch_v >= 98.0 or _stoch_v <= 2.0)
                        _cand_consec = abs(int(_mm.get('cand', _mm.get('consec', 3)) or 3))
                        _r_st_m = scan_context.get('_radar_stance') if isinstance(scan_context, dict) else None
                        _t_rej_m = float(tick_info.get('close_rejection_pips', 0.0) or 0.0) if isinstance(tick_info, dict) else 0.0
                        _t_push_m = float(tick_info.get('aligned_push_pips', 0.0) or 0.0) if isinstance(tick_info, dict) else 0.0
                        _clean_4star_brk = (
                            setup_stars >= 4
                            and has_br
                            and _cand_consec <= 3
                            and _t_rej_m <= 0.05
                            and _t_push_m >= 0.35
                            and _unified_brain_score >= 0.60
                            and _bad_count == 0
                        )
                        _rsi_v = float(_mm.get('rsi', 50.0))
                        _m1_ev_m = str((market_structure.get('M1') or {}).get('structure_event') or '').upper()
                        _m1_retest_aligned = (
                            (consensus_action == 'call' and 'BULLISH' in _m1_ev_m and 'RETEST' in _m1_ev_m)
                            or (consensus_action == 'put' and 'BEARISH' in _m1_ev_m and 'RETEST' in _m1_ev_m)
                        )
                        _retest_or_quad_impulse = (
                            setup_stars >= 4
                            and not (_extreme_pos and _extreme_stoch)
                            and _cand_consec <= 2
                            and (28.0 <= _rsi_v <= 72.0)
                            and _t_rej_m <= 0.12
                            and _t_push_m >= 0.25
                            and _unified_brain_score >= 0.62
                            and _bad_count == 0
                            and (_m1_retest_aligned or (isinstance(tick_info, dict) and tick_info.get('is_surging', False)))
                        )
                        _z_vwap_m = float(scan_context.get("_micro_z_score", 0.0) or 0.0) if isinstance(scan_context, dict) else 0.0
                        _not_vwap_overstretched = (
                            (consensus_action == "call" and _z_vwap_m < 2.10 and _pos_v < 0.94 and _stoch_v < 94.0)
                            or (consensus_action == "put" and _z_vwap_m > -2.10 and _pos_v > 0.06 and _stoch_v > 6.0)
                        )
                        _box_or_hfc_4star_brk = (
                            setup_stars >= 4
                            and _not_vwap_overstretched
                            and ("TightBox_BreakRetest" in agreeing_names or "TightBoxBreakout" in agreeing_names or globals().get("HIGH_FREQ_M1_MODE", False))
                            and _cand_consec <= 2
                            and _t_rej_m <= 0.08
                            and _ub_mp >= 0.65
                            and _unified_brain_score >= 0.58
                            and _bad_count == 0
                        )
                        _first_candle_box_break = (
                            setup_stars >= 4
                            and ("TightBox_BreakRetest" in agreeing_names or "TightBoxBreakout" in agreeing_names or bool(scan_context.get("_tick8s_golden")))
                            and _cand_consec == 1
                            and _t_rej_m <= 0.05
                            and _t_push_m >= 0.30
                            and _unified_brain_score >= 0.56
                        )
                        _is_fresh_breakout_impulse = (
                            not _has_rejection_sign
                            and _not_vwap_overstretched
                            and (
                                _first_candle_box_break
                                or _clean_4star_brk
                                or _box_or_hfc_4star_brk
                                or _retest_or_quad_impulse
                                or (
                                    not (_extreme_pos and _extreme_stoch)
                                    and _cand_consec <= 2
                                    and (
                                        (_has_valid_breakout_context(zone, consensus_action) and isinstance(tick_info, dict) and tick_info.get('is_surging', False) and _unified_brain_score >= 0.58)
                                        or (setup_stars >= 4 and _ub_ai >= 0.58 and _ub_mp >= 0.58 and _r_st_m == f"THUAN_SONG_{consensus_action.upper()}")
                                    )
                                )
                            )
                        )
                        if _is_fresh_breakout_impulse and isinstance(scan_context, dict) and scan_context.get('_low_atr_sniper_mode'):
                            scan_context['_force_2m_expiry'] = True
                        if _is_fresh_breakout_impulse:
                            log_msg(
                                f"      🚀 [MOMENTUM-BREAKOUT-PASS] Bứt phá đầu sóng (cand={_cand_consec}, surge=True, 4B={_unified_brain_score:.1%}) → vượt {momentum_result['reason']}",
                                "trade",
                            )
                            _emit_gate_event(
                                scan_context,
                                "MOMENTUM",
                                "pass",
                                f"fresh breakout impulse override: {momentum_result.get('reason')}",
                            )
                        else:
                            reason = f"[v8.5 MOMENTUM] {consensus_action.upper()} block → {momentum_result['reason']}"
                            log_msg(f"      ⛔ {reason}", "warning")

                            # v9.0.R4 FIX: chỉ log thêm error-level cho HARD-BLOCK, KHÔNG soften
                            if momentum_result.get('hard_block') or (_extreme_pos and _extreme_stoch and (_has_rejection_sign or _cand_consec >= 4)):
                                log_msg(
                                    f"      🛑 [HARD-BLOCK] Cực trị (pos={_pos_v:.2f}, stoch={_stoch_v:.0f}, cand={_cand_consec}, rej={_has_rejection_sign}) — non-overridable",
                                    "error",
                                )

                            # Cả block thường VÀ hard_block đều phải SKIP
                            wait_until_next_minute(dashboard, signal_reason=reason)
                            continue

                    elif momentum_result.get('warning'):
                        _vwap_z_now = float(scan_context.get("_micro_z_score", 0.0) or 0.0) if isinstance(scan_context, dict) else 0.0
                        _is_range_chase = (
                            (regime in ("RANGING_TIGHT", "RANGING_WIDE", "MIXED") or session == "ASIA")
                            and (
                                (consensus_action == "call" and _vwap_z_now >= 1.45)
                                or (consensus_action == "put" and _vwap_z_now <= -1.45)
                            )
                        )
                        if _is_range_chase:
                            _rc_msg = f"Đánh đuổi đỉnh/đáy kênh (VWAP Z={_vwap_z_now:+.2f}σ, {momentum_result['reason']}) trong {regime}/{session} → skip"
                            log_msg(f"      ⛔ [VWAP-EXTREME-GUARD] {_rc_msg}", "warning")
                            wait_until_next_minute(dashboard, signal_reason=_rc_msg)
                            continue
                        log_msg(
                            f"      ⚠️ [v8.5 MOMENTUM] {consensus_action.upper()} borderline → "
                            f"{momentum_result['reason']}",
                            "warning",
                        )

                    # ═══════════════════════════════════════════════════════
                    # BẮT BUỘC PHẢI GIỮ — audit trail khi momentum pass
                    # ═══════════════════════════════════════════════════════
                    _emit_gate_event(
                        scan_context,
                        "MOMENTUM",
                        "pass",
                        momentum_result.get("reason", "momentum filter passed"),
                    )
                except Exception as e:
                    logging.warning(f"Momentum check error: {e}")
                    _emit_gate_event(
                        scan_context,
                        "MOMENTUM",
                        "fallback_bypass",
                        f"{type(e).__name__}: {e}",
                        fallback=True,
                        evaluated=False,
                    )
            else:
                _emit_gate_event(
                    scan_context,
                    "MOMENTUM",
                    "pass",
                    "momentum filter disabled or analyzer unavailable",
                    evaluated=False,
                )
            if ENABLE_KB_SOFT_VETO and _knowledge_brain is not None and _knowledge_brain.is_ready():
                primary_pattern = agreeing_names[0] if agreeing_names else None
                if primary_pattern:
                    log_msg(
                        f"      🧠 [KB] entering veto check for {primary_pattern}...",
                        "trade"
                    )
                    kb_ctx_veto = {
                        'session': session,
                        'regime': regime,
                        'zone_stars': zone_stars,
                        'zone_is_edge': zone_is_edge_early,
                        'trend_m5': trend,
                        'trend_m15': t15,
                        'sideways': sideways,
                        'sideways_m15': s15,
                        'vol_ratio': _vol_ratio,
                        'pa_count': pa_effective_count,
                    }
                    try:
                        kb_thr_now = adapt['kb_veto_thr']
                        kb_veto_limit = kb_thr_now + KB_VETO_MARGIN
                        q_veto, kb_fallback, kb_error = _knowledge_brain.score_blended(
                            primary_pattern, consensus_action, kb_ctx_veto,
                        )
                        log_msg(
                            f"      🧠 KB-VETO check: {primary_pattern} "
                            f"{consensus_action.upper()} q={q_veto:.3f} "
                            f"(thr={kb_thr_now:.3f}+{KB_VETO_MARGIN:.3f}"
                            f"={kb_veto_limit:.3f})",
                            "trade")
                        if q_veto < kb_veto_limit:
                            hard_veto = (
                                m5_opposite
                                and _atr_for_quality / PIP_SIZE < 3.0
                                and q_veto < 0.45
                                and not has_br
                            )
                            if hard_veto:
                                _emit_gate_event(
                                    scan_context,
                                    "KB_VETO",
                                    "block",
                                    f"countertrend + low ATR + q={q_veto:.3f} < 0.45"
                                    + (f"; scoring fallback: {kb_error}" if kb_fallback else ""),
                                    fallback=kb_fallback,
                                )
                                log_msg(
                                    f"      ⛔ [KB-HARD-VETO] countertrend + low-ATR "
                                    f"+ q={q_veto:.3f} < 0.45 -> skip",
                                    "warning")
                                wait_until_next_minute(dashboard)
                                continue
                            _emit_gate_event(
                                scan_context,
                                "KB_VETO",
                                "block",
                                f"q={q_veto:.3f} < threshold {kb_veto_limit:.3f} (override disabled for KB_VETO)"
                                + (f"; scoring fallback: {kb_error}" if kb_fallback else ""),
                                fallback=kb_fallback,
                            )
                            log_msg(
                                f"      ⛔ [KB-VETO] q={q_veto:.3f} < "
                                f"{kb_veto_limit:.3f} (override blocked) → skip",
                                "warning")
                            wait_until_next_minute(dashboard)
                            continue

                        else:
                            _emit_gate_event(
                                scan_context,
                                "KB_VETO",
                                "pass",
                                f"q={q_veto:.3f} >= threshold {kb_veto_limit:.3f}"
                                + (f"; scoring fallback: {kb_error}" if kb_fallback else ""),
                                fallback=kb_fallback,
                            )
                    except Exception as e:
                        logging.warning(f"KB veto error: {e}")
                        _emit_gate_event(
                            scan_context,
                            "KB_VETO",
                            "fallback_bypass",
                            f"{type(e).__name__}: {e}",
                            fallback=True,
                            evaluated=False,
                        )
            else:
                _emit_gate_event(
                    scan_context,
                    "KB_VETO",
                    "pass",
                    "KB soft veto disabled or KnowledgeBrain unavailable",
                    evaluated=False,
                )
# ─── Dòng ~8500-8522: sau khi tất cả filter pass, trước khi build pattern_tag ───


            _tf_badge = (
                "M1-ASIA-2m"
                if (isinstance(scan_context, dict) and scan_context.get("_asia_channel_hit") == consensus_action)
                else (
                    "M1-SNIPER-2m"
                    if (isinstance(scan_context, dict) and scan_context.get("_low_atr_sniper_mode"))
                    else "M1"
                )
            )
            pattern_tag = f"[{_tf_badge}] " + _build_trade_pattern_tag(agreeing_names, zone_bonus)


            debug_id = uuid.uuid4().hex
            signal_debug = {
                "debug_id": debug_id, "asset": TRADING_ASSET,
                "timeframe_seconds": CANDLE_TIME, "option_type": OPTION_TYPE,
                "amount": dashboard.get_invest_amount(),
                "expiry_minutes": TRADE_EXPIRY_MINUTES, "action": consensus_action,
                "pattern_tag": pattern_tag,
                "signals": [{"pattern": n, "direction": d, "source": s}
                             for n, d, s in all_signals],
                "agreed_patterns": agreeing_names, "neutral_patterns": neutral_names,
                "setup_stars": setup_stars, "setup_reason": setup_reason,
                "pa_effective_count": pa_effective_count,
                "pa_detector_count": len(pa_patterns_in_agree),
                "trend": trend, "trend15": t15, "sideways": sideways, "sideways15": s15,
                "zone_stars": zone_stars, "zone_stars_early": zone_stars_early,
                "zone_is_edge": zone_is_edge_early,
                "zone_ext_applied": zone_ext_applied,
                "minor_zone_soft_pass": bool(minor_zone_soft_pass_reasons),
                "minor_zone_soft_pass_reasons": minor_zone_soft_pass_reasons,
                "minor_zone_soft_pass_min_stars": (
                    MINOR_ZONE_TREND_OVERRIDE_MIN_STARS
                ),
                "zone": zone, "regime": regime, "session": session,
                "scan_started_late": scan_started_late,
                "scan_start_second": now.second,
                "entry_check_second": None,
                "override": override, "override_reason": override_reason,
                "countertrend_confirmation": countertrend_confirmation,
                "signal_candle": last.to_dict(), "previous_candle": prev.to_dict(),
                "m5_candle_position": m5_position,
                "m5_boundary_live_trade_skipped": skip_live_trade_m5_slot,
                "strategy_369": sig369, "strategy_369_reason": reason369,
                "pa_patterns": pa_patterns,
                "momentum_pa_pattern_enabled": ENABLE_MOMENTUM_PA_PATTERN,
                "momentum": _momentum_metrics,
                "learning_filter": learning_filter_debug,
                "market_structure": market_structure,
                "swing_retest_action": swing_retest_action,
                "candle_score": candle_score_res,
            }
            _emit_trade_debug_event("signal_ready", scan_context, **signal_debug)

            if skip_live_trade_m5_slot:
                reason = (
                    f"M{m5_position} candle analyzed; live trade is disabled "
                    "for M0/M4"
                )
                log_msg(
                    f"      ⛔ [M5-TRADE-TIMING] {reason} → skip",
                    "warning",
                )
                _emit_trade_debug_event(
                    "signal_skipped_m5_boundary", scan_context, **signal_debug
                )
                wait_until_next_minute(dashboard, signal_reason=reason)
                continue

            in_cd, cd_rem = _is_asset_in_cooldown(TRADING_ASSET)
            if in_cd:
                _emit_gate_event(
                    scan_context,
                    "COOLDOWN",
                    "block",
                    f"{TRADING_ASSET} cooldown has {cd_rem}s remaining",
                )
                log_msg(f"⚡ SIGNAL {consensus_action.upper()} but cooldown {cd_rem}s → NO ORDER",
                        "warning")
                wait_until_next_minute(dashboard)
                continue
            _emit_gate_event(
                scan_context,
                "COOLDOWN",
                "pass",
                f"{TRADING_ASSET} is not in cooldown",
            )

            entry_check_time = datetime.now()
            if will_trade and not _is_live_entry_window_open(now, entry_check_time):
                scan_started_late = True
                will_trade = False
                signal_debug["scan_started_late"] = True
                signal_debug["entry_check_second"] = entry_check_time.second
                log_msg(
                    f"      ⛔ [SCAN-LATE] analysis completed at second "
                    f"{entry_check_time.second}; live order disabled → skip",
                    "warning",
                )
                _emit_gate_event(
                    scan_context,
                    "SCAN_LATE",
                    "skip",
                    f"analysis completed at second {entry_check_time.second}; "
                    "live order disabled",
                )
                _emit_trade_debug_event(
                    "signal_skipped_late_scan", scan_context, **signal_debug
                )

            if not will_trade:
                if weekend_observation:
                    reason = "weekend observation guard"
                elif ENABLE_ASSET_CHECK and asset_status == "CLOSED":
                    reason = "asset CLOSED"
                elif ENABLE_ASSET_CHECK and asset_status != "OPEN":
                    reason = f"asset availability {asset_status}"
                elif scan_started_late:
                    reason = (
                        f"scan started at second {now.second}; "
                        "late scan is analysis-only"
                    )
                else:
                    reason = "risk manager paused orders"
                log_msg(
                    f"⚡ SIGNAL {consensus_action.upper()} but {reason} → NO ORDER",
                    "warning",
                )
                wait_until_next_minute(dashboard)
                continue

            # v13.0: EXHAUSTION TRAP GUARD — _EXHAUSTION_TRAP_GUARD_APPLIED
            _exh_trap = False
            _exh_signals = 0
            _exh_detail = ""
            try:
                _exh_mom = None
                for _mk in ('momentum_metrics', 'momentum_info', 'mom_metrics', 'mom'):
                    _mv = locals().get(_mk)
                    if isinstance(_mv, dict):
                        _exh_mom = _mv
                        break
                if _exh_mom is None:
                    _exh_mom = {}
                _exh_last = locals().get('last') or locals().get('last_row')
                _exh_act = locals().get('consensus_action') or locals().get('action')
                if _exh_last is not None and _exh_act:
                    _exh_candle = {
                        'open': float(_exh_last['open']),
                        'high': float(_exh_last['high']),
                        'low': float(_exh_last['low']),
                        'close': float(_exh_last['close']),
                    }
                    _exh_trap, _exh_signals, _exh_detail = _is_exhaustion_trap(
                        _exh_candle, _exh_mom, _exh_act, float(atr_params.get('atr_pips', 1.0) or 1.0)
                    )
            except Exception:
                _exh_trap = False

            if _exh_trap and _exh_signals >= 6:
                log_msg(
                    f"      ⛔ [EXHAUSTION-TRAP] 6/6 ({_exh_detail}) → hard skip",
                    "warning",
                )
                try:
                    wait_until_next_minute(dashboard)
                except Exception:
                    pass
                continue
            elif _exh_trap and _exh_signals >= 4:
                log_msg(
                    f"      ⚠️ [EXHAUSTION-SOFT] {_exh_signals}/6 ({_exh_detail}) → stake×0.3",
                    "trade",
                )
                try:
                    if isinstance(scan_context, dict):
                        scan_context['_stake_multiplier'] = (
                            scan_context.get('_stake_multiplier', 1.0) * 0.3
                        )
                except Exception:
                    pass

            log_msg(f"SIGNAL {consensus_action.upper()} ({pattern_tag}) on {TRADING_ASSET} - submit",
                    "trade")

            # Chốt chặn chống tự đối ứng (Hedge) khi đang có lệnh pending chưa hết hạn
            _open_pendings = [
                pt for pt in (stats.data.get("pending") or [])
                if float(pt.get("expiry_at", 0) or 0) > time.time()
            ]
            if _open_pendings:
                _last_p = _open_pendings[-1]
                _p_dir = str(_last_p.get("action", "")).lower()
                if _p_dir in ("call", "put") and _p_dir != consensus_action:
                    _hdg_msg = f"Đang có lệnh {_p_dir.upper()} (ID:{_last_p.get('id')}) chưa chốt → cấm mở lệnh ngược chiều {consensus_action.upper()}"
                    _emit_gate_event(scan_context, "PENDING_OPPOSITE_LOCK", "block", _hdg_msg)
                    log_msg(f"      ⛔ [PENDING-OPPOSITE-LOCK] {_hdg_msg} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_hdg_msg)
                    continue
                elif len(_open_pendings) >= 2:
                    _hdg_msg = f"Đã có {len(_open_pendings)} lệnh đang mở → tạm dừng mở thêm"
                    _emit_gate_event(scan_context, "PENDING_MAX_LOCK", "block", _hdg_msg)
                    log_msg(f"      ⛔ [PENDING-MAX-LOCK] {_hdg_msg} → skip", "warning")
                    wait_until_next_minute(dashboard, signal_reason=_hdg_msg)
                    continue


            if _balance_unavailable:
                _emit_gate_event(
                    scan_context,
                    "BALANCE",
                    "block",
                    "balance unavailable; order placement blocked",
                )
                log_msg(
                    f"      ⛔ Balance unavailable — order blocked",
                    "warning"
                )
                wait_until_next_minute(dashboard)
                continue
            _emit_gate_event(
                scan_context,
                "BALANCE",
                "pass",
                "balance is available for order placement",
            )

            # ═══ v9.5: COLD-START COMBO-AWARE ═══
            cold_start_pattern = None
            cold_start_decision = None
            cold_start_quality = None
            cold_start_fallback = False
            cold_start_error = None

            if ENABLE_COLD_START_GATE:
                # ─── Bước 1: Brain ready check ───
                if (
                    _knowledge_brain is None
                    or not _knowledge_brain.is_ready()
                ):
                    reason = "KnowledgeBrain is unavailable"
                    _emit_gate_event(scan_context, "COLD_START", "block", reason)
                    log_msg(f"      ⛔ [COLD-START] {reason} → skip", "warning")
                    wait_until_next_minute(dashboard)
                    continue

                # ─── Bước 2: Lọc patterns có vote ───
                _cs_patterns_raw = [
                    p for p in (agreeing_names or [])
                    if p not in NO_VOTE_PATTERNS
                ]
                if not _cs_patterns_raw:
                    reason = "no voting patterns available"
                    _emit_gate_event(scan_context, "COLD_START", "block", reason)
                    log_msg(f"      ⛔ [COLD-START] {reason} → skip", "warning")
                    wait_until_next_minute(dashboard)
                    continue

                # ─── Bước 3: Build context TRƯỚC (để score từng pattern) ───
                cold_start_context = {
                    "session": session,
                    "regime": regime,
                    "zone_stars": zone_stars,
                    "zone_is_edge": zone_is_edge_early,
                    "trend_m5": trend,
                    "trend_m15": t15,
                    "sideways": sideways,
                    "sideways_m15": s15,
                    "vol_ratio": _vol_ratio,
                    "pa_count": pa_effective_count,
                }

                # ─── Bước 4: Score quality cho TẤT CẢ patterns ───
                _cs_quality_map = {}
                _cs_status_map = {}
                for _p_try in _cs_patterns_raw:
                    _cs_status_map[_p_try] = (
                        "active"
                        if _p_try in _knowledge_brain.PATTERN_PRIORS
                        else "candidate"
                    )
                    try:
                        _q_raw, _fb_raw, _err_raw = _knowledge_brain.score_with_status(
                            _p_try,
                            consensus_action,
                            cold_start_context,
                            source="live",
                        )
                        _q_float = (
                            float(_q_raw)
                            if (not isinstance(_q_raw, bool)
                                and isinstance(_q_raw, (int, float))
                                and math.isfinite(float(_q_raw)))
                            else 0.5
                        )
                    except Exception:
                        _q_float = 0.5
                    _cs_quality_map[_p_try] = _q_float

                # ─── Bước 5: Sort theo quality desc ───
                _cs_patterns_sorted = sorted(
                    _cs_patterns_raw,
                    key=lambda p: -_cs_quality_map.get(p, 0.5),
                )

                # ─── Bước 6: Loop tìm pattern ALLOWED đầu tiên ───
                _cs_found_allowed = False
                for _p_try in _cs_patterns_sorted:
                    try:
                        _d_try = cold_start_eval(
                            _knowledge_brain,
                            _p_try,
                            _cs_status_map[_p_try],
                            max_samples=COLD_START_MAX_SAMPLES,
                            quality_floor=COLD_START_QUALITY_FLOOR,
                            active_quality_floor=COLD_START_ACTIVE_QUALITY_FLOOR,
                            hard_disable=COLD_START_HARD_DISABLE,
                        )
                    except Exception as _e_try:
                        cold_start_error = str(_e_try)
                        continue

                    if not _d_try.allowed:
                        continue

                    _q_try = _cs_quality_map.get(_p_try, 0.5)
                    # quality_valid check
                    if (isinstance(_q_try, bool)
                            or not isinstance(_q_try, (int, float))
                            or not math.isfinite(_q_try)):
                        continue
                    if _q_try < _d_try.quality_floor - 1e-6:
                        continue

                    # ✅ Tìm được pattern pass
                    cold_start_pattern = _p_try
                    cold_start_decision = _d_try
                    cold_start_quality = _q_try
                    cold_start_fallback = False
                    cold_start_error = None
                    _cs_found_allowed = True
                    if len(_cs_patterns_sorted) > 1:
                        log_msg(
                            f"      ✅ [COLD-START] combo pass — "
                            f"best={_p_try}({_q_try:.2f}) "
                            f"from {len(_cs_patterns_sorted)} patterns",
                            "trade",
                        )
                    break

                # ─── Bước 7: Không pattern nào pass → nới cho cấu trúc BreakRetest/Trendline 4★ (q >= 0.48) ───
                if not _cs_found_allowed and "BreakRetest" in _cs_patterns_sorted and setup_stars >= 4:
                    _best_p0 = _cs_patterns_sorted[0]
                    _best_q0 = _cs_quality_map.get(_best_p0, 0.5)
                    if _best_q0 >= 0.48:
                        cold_start_pattern = "BreakRetest"
                        cold_start_quality = _best_q0
                        _cs_found_allowed = True
                        log_msg(f"      ✅ [COLD-START-STRUCT] Cấu trúc BreakRetest/Trendline {setup_stars}★ (best_q={_best_q0:.2f} >= 0.48) → allow", "trade")

                if not _cs_found_allowed and setup_stars >= 3 and _unified_brain_score >= 0.55:
                    _best_p_u = _cs_patterns_sorted[0]
                    _best_q_u = _cs_quality_map.get(_best_p_u, 0.5)
                    if _best_q_u >= 0.48:
                        cold_start_pattern = _best_p_u
                        cold_start_quality = _best_q_u
                        _cs_found_allowed = True
                        log_msg(f"      ✅ [COLD-START-4BRAIN] 4B={_unified_brain_score:.1%} + {setup_stars}★ (q={_best_q_u:.2f} >= 0.48) → allow", "trade")

                if not _cs_found_allowed:
                    _best_p = _cs_patterns_sorted[0] if _cs_patterns_sorted else "unknown"
                    _best_q = _cs_quality_map.get(_best_p, 0.5)
                    reason = (
                        f"all patterns blocked (best: {_best_p} q={_best_q:.2f}, "
                        f"total {len(_cs_patterns_sorted)} patterns)"
                    )
                    _emit_gate_event(
                        scan_context, "COLD_START", "block", reason,
                        fallback=False,
                    )
                    log_msg(f"      ⛔ [COLD-START] {reason} → skip", "warning")
                    _emit_trade_debug_event(
                        "cold_start_gate_block",
                        scan_context,
                        asset=TRADING_ASSET,
                        action=consensus_action,
                        patterns_tried=_cs_patterns_sorted,
                        quality_map=_cs_quality_map,
                    )
                    wait_until_next_minute(dashboard)
                    continue

                # ─── Bước 8: Pass event (an toàn khi cold_start_decision là None từ bypass) ───
                _cs_floor_val = float(cold_start_decision.quality_floor) if cold_start_decision is not None else 0.48
                _emit_gate_event(
                    scan_context,
                    "COLD_START",
                    "pass",
                    f"{cold_start_pattern} quality={cold_start_quality:.2f} "
                    f"meets {_cs_floor_val:.2f} floor",
                    fallback=cold_start_fallback,
                )

            else:
                _emit_gate_event(
                    scan_context,
                    "COLD_START",
                    "pass",
                    "cold-start gate disabled",
                    evaluated=False,
                )

            trade_placed = False
            lock_acquired = dashboard.trade_lock.acquire(timeout=TRADE_LOCK_TIMEOUT)
            if not lock_acquired:
                _emit_gate_event(
                    scan_context,
                    "TRADE_LOCK",
                    "block",
                    "could not acquire trade lock before timeout",
                )
                log_msg("      Cannot acquire trade lock", "warning")
                wait_until_next_minute(dashboard)
                continue

            try:
                if not dashboard.is_running():
                    _emit_gate_event(
                        scan_context,
                        "BOT_STATE",
                        "block",
                        "bot paused before order placement",
                    )
                    log_msg("      Bot paused; cancel order")
                    wait_until_next_minute(dashboard)
                    continue
                if not license_client.check():
                    _emit_gate_event(
                        scan_context,
                        "LICENSE",
                        "block",
                        "license check failed before order placement",
                    )
                    license_state = license_client.snapshot()
                    dashboard.pause_for_license(license_state, trade_lock_held=True)
                    log_msg("      License invalid; blocked.", "warning")
                    continue
                _emit_gate_event(
                    scan_context,
                    "LICENSE",
                    "pass",
                    "license check passed before order placement",
                )

                try:
                    base_unit = dashboard.get_invest_amount()
                    if base_unit is None:
                        _emit_gate_event(
                            scan_context,
                            "STAKE",
                            "block",
                            "stake unavailable",
                        )
                        log_msg("      Stake unavailable; blocked.", "warning")
                        continue
                    # Smart Sizing chuẩn theo trần License + soft-gate multipliers
                    _sm = 1.0
                    if isinstance(scan_context, dict):
                        _sm = scan_context.get('_stake_multiplier', 1.0)
                        try:
                            _sm = float(_sm)
                        except (TypeError, ValueError):
                            _sm = 1.0

                    _ss_mult, _ss_reason = _compute_smart_sizing_mult(
                        unified_score=_unified_brain_score,
                        mp_win_prob=_ub_mp,
                        setup_stars=setup_stars,
                        has_elite=bool(scan_context.get("_evolver_elite_pa")),
                        radar_aligned=(
                            scan_context.get("_radar_fav_dir") == consensus_action
                        ),
                    )
                    _total_mult = max(0.35, min(1.00, _sm * _ss_mult))
                    stake_usd = min(float(base_unit), round(max(1.0, base_unit * _total_mult), 2))

                    _bal_cap = _get_last_balance()
                    if _bal_cap and _bal_cap > 0:
                        stake_usd = min(stake_usd, round(_bal_cap * 0.12, 2))
                        stake_usd = max(1.0, stake_usd)

                    log_msg(
                        f"      💰 [SMART-SIZING] {_ss_reason} | license_max=${base_unit:.2f} × {_total_mult:.2f} = ${stake_usd:.2f}",
                        "trade",
                    )
                    if not math.isfinite(float(stake_usd)) or stake_usd <= 0:
                        reason = f"invalid license stake {stake_usd}"
                        _emit_gate_event(
                            scan_context,
                            "STAKE",
                            "block",
                            reason,
                        )
                        log_msg(f"      ⛔ [STAKE] {reason} → skip", "warning")
                        continue
                    _emit_gate_event(
                        scan_context,
                        "STAKE",
                        "pass",
                        f"license stake is ${stake_usd:.2f}",
                    )
                    if cold_start_decision is not None:
                        log_msg(
                            f"      [GATE] {cold_start_pattern} TRADE | "
                            f"quality={cold_start_quality:.2f} | stake=${stake_usd:.2f} "
                            f"({cold_start_decision.reason}, "
                            f"samples={cold_start_decision.samples_so_far})",
                            "trade",
                        )
                    current_count = _get_trades_today()
                    log_msg(f"      [v8.3] Trades today: {current_count} -> checking {current_count + 1}")
                    license_client.assert_trade_allowed(stake_usd, current_count + 1)
                except LicenseLimitExceeded as error:
                    _emit_gate_event(
                        scan_context,
                        "LICENSE_TRADE_LIMIT",
                        "block",
                        str(error),
                    )
                    log_msg(f"      ⛔ [LICENSE-LIMIT] {error}", "warning")
                    log_msg(
                        f"      💡 GỢI Ý: Kiểm tra license — có thể đã dùng hết trade/ngày, "
                        f"key hết hạn, hoặc stake vượt cap. Chạy: cat config.py | grep LICENSE",
                        "warning",
                    )
                    continue
                except Exception as error:
                    # v9.7 FIX: bắt MỌI exception khác từ assert_trade_allowed
                    # (LicenseError, ConnectionError, ValidationError, ...)
                    _emit_gate_event(
                        scan_context,
                        "LICENSE_ERROR",
                        "block",
                        f"{type(error).__name__}: {error}",
                    )
                    log_msg(
                        f"      ⛔ [LICENSE-ERROR] {type(error).__name__}: {error}",
                        "warning",
                    )
                    log_msg(
                        f"      💡 License từ chối trade — có thể: key hết hạn, "
                        f"sai email, hoặc license server không phản hồi.",
                        "warning",
                    )
                    continue
                _emit_gate_event(
                    scan_context,
                    "LICENSE_TRADE_LIMIT",
                    "pass",
                    "stake and trade count allowed by license",
                )

                if _is_otc_asset(TRADING_ASSET):
                    reason = f"configured asset {TRADING_ASSET!r} is OTC"
                    _emit_gate_event(scan_context, "OTC_GUARD", "block", reason)
                    log_msg(f"      ⛔ [OTC-GUARD] {reason} → skip", "warning")
                    dashboard.update(bot_status="OTC blocked")
                    continue

                log_msg(f"      Option: {OPTION_TYPE} | Asset: {TRADING_ASSET} | Expiry: {TRADE_EXPIRY_MINUTES}m")
                # v8.12: EARLY ENTRY — log only (shadow mode, chưa thực thi)
                try:
                    if tick_info and tick_info.get('available'):
                        _tick_age = time.time() - float(tick_info.get('last_sample_ts', time.time()))
                        _early_ok, _early_reason = should_use_early_entry(setup_stars, tick_info, _tick_age)
                        if _early_ok:
                            log_msg(f"      ⚡ [EARLY-ENTRY-SHADOW] {_early_reason} (would enter early)", "trade")
                except (NameError, AttributeError, TypeError) as _ee_err:
                    logging.warning(f"[EARLY-ENTRY] skip: {_ee_err}")
                # ═══════════════════════════════════════════════════════
                # v9.6 CRITICAL — COMBO-BLACKLIST GUARD
                # Từ 16,386 lệnh 30 ngày: 40.8% là combo WR 48% (âm tiền).
                # Block ngay trước execute → tiết kiệm phí + tăng WR tổng.
                # ═══════════════════════════════════════════════════════
                try:
                    _skip_combo, _combo_reason = _check_combo_blacklist(agreeing_names)
                    if _skip_combo:
                        _emit_gate_event(scan_context, "COMBO-BLACKLIST", "block", _combo_reason)
                        log_msg(f"      ⛔ [{_combo_reason}] → skip", "warning")
                        wait_until_next_minute(dashboard, signal_reason=_combo_reason)
                        continue
                except Exception as _ccb_e:
                    log_msg(f"      ⚠️ [COMBO-BLACKLIST] fail-open: {_ccb_e}", "warning")

                with _phase("execute_trade"):
# v8.15 FIX-2b: refresh tick ngay trước submit (LOG-ONLY, chưa cancel)
                    try:
                        if 'tick_tracker' in globals() and globals()['tick_tracker'] is not None:
                            _f2b_dir = 'put' if 'PUT' in str(consensus_action).upper() else 'call'
                            _f2b_snap = globals()['tick_tracker'].analyze_last_closed_candle(_f2b_dir, window_sec=8.0)
                            if _f2b_snap and _f2b_snap.get('available'):
                                _f2b_rej = float(_f2b_snap.get('close_rejection_pips', 0.0) or 0.0)
                                _f2b_vel = float(_f2b_snap.get('velocity_ratio', 1.0) or 1.0)
                                _f2b_push = float(_f2b_snap.get('aligned_push_pips', 0.0) or 0.0)
                                log_msg(f"      🔄 [FIX-2b] Refresh tick: push={_f2b_push:+.2f}p vel={_f2b_vel:.2f}x rej={_f2b_rej:.2f}p", "trade")
                                if _f2b_rej >= 0.15:
                                    log_msg(f"      ⚠️ [FIX-2b] rej={_f2b_rej:.2f}p >= 0.15p — CẢNH BÁO (chưa cancel, cần review thủ công)", "trade")
                                if _f2b_vel < 0.45:
                                    log_msg(f"      ⚠️ [FIX-2b] vel={_f2b_vel:.2f}x < 0.45x — CẢNH BÁO momentum chết", "trade")
                    except Exception as _f2b_e:
                        log_msg(f"      ⚠️ [FIX-2b] refresh fail: {_f2b_e}", "warning")
                    # v9.x: Meta-Labeler Gate - Stage-2 ML check
                    _meta_gate_ok = True
                    if ENABLE_NEW_META_LABELER and _meta_labeler_gate is not None:
                        try:
                            _sig_for_gate = {
                                "direction": consensus_action,
                                "pattern_id": "+".join(agreeing_names) if agreeing_names else "unknown",
                                "meta": {
                                    "setup_stars": setup_stars,
                                    "zone_stars": zone_stars,
                                    "regime": regime,
                                    "session": session,
                                },
                            }
                            _ok_gate, _p_win_gate, _reason_gate = should_take_signal(
                                signal=_sig_for_gate,
                                df=df,
                                regime=regime,
                                meta_labeler=_meta_labeler_gate,
                            )
                            _meta_gate_ok = True  # SHADOW MODE: log only, khong chan trade
                            log_msg(f"      🎯 [META-GATE] {_reason_gate}", "trade")
                        except Exception as _g_err:
                            log_msg(f"      ⚠️ [META-GATE] fail-open: {_g_err}", "warning")
                            _meta_gate_ok = True
                    if not _meta_gate_ok:
                        log_msg(f"      ❌ [META-GATE] REJECT {consensus_action.upper()} — skip", "trade")
                        wait_until_next_minute(dashboard)
                        continue

                    # [v18-VOTE-INSERT] FLOW WEIGHTED VOTE
                    try:
                        _v18_vote_action, _v18_stake_mult, _v18_reason = _v18_flow_vote(
                            consensus_action,
                            locals().get("setup_stars", 0) or 0,
                            (scan_context if isinstance(scan_context, dict) else {}).get("_v5_flow_signal"),
                        )
                        log_msg(f"      [FLOW-VOTE] {_v18_reason}", "trade")
                        if _v18_vote_action == "skip" and not FLOW_VOTING_DRY_RUN:
                            log_msg("      [FLOW-VOTE] SKIP — flow override (candle weak)", "warning")
                            wait_until_next_minute(dashboard)
                            continue
                        elif _v18_stake_mult < 1.0 and not FLOW_VOTING_DRY_RUN:
                            _v18_old = stake_usd
                            stake_usd = max(1.0, stake_usd * _v18_stake_mult)
                            log_msg(f"      [FLOW-VOTE] stake {_v18_old:.2f} -> {stake_usd:.2f}", "trade")
                    except Exception as _v18_e:
                        log_msg(f"      [FLOW-VOTE] error (fallback to normal): {_v18_e}", "warning")

                    if isinstance(scan_context, dict) and scan_context.get("_force_2m_expiry"):
                        _dyn_expiry, _dyn_exp_reason = 2, "Momentum-Overextended Bypass / LOW-ATR-SNIPER -> 2m an toàn qua nhịp hồi"
                    else:
                        _dyn_expiry, _dyn_exp_reason = _select_dynamic_expiry_minutes(
                        agreeing_names,
                        tick_info if isinstance(tick_info, dict) else None,
                        scan_context.get("_radar_stance") if isinstance(scan_context, dict) else None,
                        base_expiry=TRADE_EXPIRY_MINUTES,
                    )
                    log_msg(f"      ⏱️ [DYNAMIC-EXPIRY] {_dyn_exp_reason}", "trade")

                    _bpe_px, _bpe_gain, _bpe_msg = _wait_for_better_entry_price(
                        tick_tracker_obj=tick_tracker,
                        iq_client=iq,
                        asset=TRADING_ASSET,
                        action=consensus_action,
                        ref_price=float(last['close']),
                        pip_size=PIP_SIZE,
                        min_pullback_pips=0.15,
                        max_wait_sec=3.0,
                    )
                    log_msg(f"      🎯 [BETTER-ENTRY] {_bpe_msg}", "trade")

                    success, trade_id, uncertain = execute_trade(
                        iq, TRADING_ASSET, consensus_action, stake_usd, _dyn_expiry,
                        pattern_tag, option_type=OPTION_TYPE, debug_id=debug_id)
                # v8.12.1: RETRY ON ASSET_CLOSED (transient broker glitch)
                # Broker đôi khi throw "asset is not available"/"closed" tạm thời
                # trong 1-3s (rate limit, reconnect) — retry 1 lần sau 1s
                if not success and uncertain == 'asset_closed':
                    log_msg(f"      ⚠️ [RETRY] asset_closed → retry in 1s", "warning")
                    if _stop_event.wait(1.0):              # ← ĐỔI time.sleep thành wait (interrupt được)
                        continue
                    with _phase("execute_trade_retry"):
                        success, trade_id, uncertain = execute_trade(
                            iq, TRADING_ASSET, consensus_action, stake_usd, TRADE_EXPIRY_MINUTES,
                            pattern_tag, option_type=OPTION_TYPE, debug_id=f"{debug_id}_r1")
                    if success:
                        log_msg(f"      ✅ [RETRY] Success on 2nd attempt", "trade")
                    else:
                        log_msg(f"      ❌ [RETRY] Failed again: {uncertain}", "warning")
                if not success:
                    if uncertain == "otc_blocked":
                        reason = f"asset {TRADING_ASSET!r} is OTC"
                        _emit_gate_event(scan_context, "OTC_GUARD", "block", reason)
                        log_msg(
                            f"      ⛔ [OTC-GUARD] {reason} → skip",
                            "warning",
                        )
                        dashboard.update(bot_status="OTC blocked")
                        continue
                    _emit_trade_debug_event("signal_order_failed", scan_context, **signal_debug,
                                     success=False, trade_id=None, timed_out=False,
                                     submission_uncertain=(uncertain == 'unknown'))
                    if uncertain == 'unknown':
                        _increment_trades_today()
                    if uncertain == 'asset_closed':
                        log_msg(f"      Broker: asset closed -> cooldown", "warning")
                    else:
                        log_msg(f"      Broker rejected ({uncertain or 'unknown'})", "warning")
                    _set_asset_cooldown(TRADING_ASSET, ASSET_COOLDOWN_ON_FAILURE)
                    dashboard.update(bot_status="Broker rejected")
                else:
                    trade_placed = True
                    _last_trade_time['ts'] = time.time()
                    _emit_trade_debug_event(
                        "signal_order_succeeded",
                        scan_context,
                        debug_id=debug_id,
                        trade_id=trade_id,
                        option_type=OPTION_TYPE,
                    )

                    # v11.0-fix: fallback an toàn cho biến có thể không tồn tại
                    _kb_t15 = locals().get('t15') or locals().get('trend_m15') or 0
                    _kb_s15 = locals().get('s15') or locals().get('sideways_m15') or False
                    _kb_vr = locals().get('_vol_ratio') or locals().get('vol_ratio') or 1.0
                    kb_contexts = [
                        {
                            'pattern': s[0], 'action': s[1],
                            'session': session,
                            'regime': regime,
                            'zone_stars': zone_stars_early,
                            'zone_is_edge': zone_is_edge_early,
                            'trend_m5': trend, 'trend_m15': _kb_t15,
                            'sideways': sideways, 'sideways_m15': _kb_s15,
                            'vol_ratio': _kb_vr,
                            'pa_count': pa_effective_count,
                            'rsi': _momentum_metrics['rsi'] if _momentum_metrics else None,
                            'position_in_range': _momentum_metrics['pos'] if _momentum_metrics else None,
                        } for s in agreeing
                    ]

                    if _dyn_expiry >= 5:
                        globals()["_active_m5_trade"] = {
                            "id": trade_id,
                            "dir": consensus_action,
                            "entry": float(last["close"]),
                            "exp_ts": time.time() + (_dyn_expiry * 60),
                        }
                    stats.add_pending(trade_id, consensus_action, pattern_tag,
                                       stake_usd, _dyn_expiry * 60,
                                       option_type=OPTION_TYPE,
                                       features={'sim_vec': _sim_features} if '_sim_features' in locals() else None,
                                       kb_contexts=kb_contexts)
                    tracker.track(
                        trade_id,
                        consensus_action,
                        stake_usd,
                        time.time() + (_dyn_expiry * 60),
                        entry_price=float(last['close']),
                        balance_before=cur_balance,
                        asset=TRADING_ASSET,
                        pattern=pattern_tag,
                        kb_contexts=kb_contexts,
                        setup_score=setup_stars,
                        regime=regime,
                        zone_stars=zone_stars,
                        pa_patterns=pa_patterns_in_agree,
                        rsi=(
                            momentum_metrics_for_journal.get("rsi")
                            if momentum_metrics_for_journal else None
                        ),
                        position_in_range=(
                            momentum_metrics_for_journal.get("pos")
                            if momentum_metrics_for_journal else None
                        ),
                        stoch=(
                            momentum_metrics_for_journal.get("stoch")
                            if momentum_metrics_for_journal else None
                        ),
                        ma_dist=(
                            momentum_metrics_for_journal.get("ma_dist")
                            if momentum_metrics_for_journal else None
                        ),
                    )
                    _increment_trades_today()
                    _send_n8n_signal_async({
                        "event": "ENTRY",
                        "asset": TRADING_ASSET,
                        "side": consensus_action.upper(),
                        "pattern": pattern_tag,
                        "price": float(last['close']),
                        "stars": int(setup_stars),
                        "session": session,
                        "expiry": f"{TRADE_EXPIRY_MINUTES}m",
                        "brain_score": f"{locals().get('_unified_brain_score', 0.0):.1%}",
                        "tick_push": f"{tick_info.get('aligned_push_pips', 0.0):+.2f}p" if isinstance(tick_info, dict) and tick_info.get('available') else "N/A",
                        "time": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                    })
                    log_msg(f"      Trade ID: {trade_id} [today #{_get_trades_today()}] | "
                            f"KB tracking: {[s[0] for s in agreeing]}", "trade")
                    dashboard.update(
                        bot_status=f"Entered {consensus_action.upper()} {TRADING_ASSET}",
                        current_signal=consensus_action.upper(),
                        current_signal_reason=(
                            f"Order placed: {consensus_action.upper()} {TRADING_ASSET} "
                            f"({pattern_tag})."
                        ),
                    )
            finally:
                try:
                    dashboard.trade_lock.release()
                except Exception:
                    pass

            _heartbeat()
            try:
                with _phase("after_trade"):
                    bal_after = _get_balance(iq, default=cur_balance, name="after_trade")
                dashboard.update(current_balance=bal_after)
            except Exception:
                pass
            stats.display_compact(cur_balance)
            wait_until_next_minute(dashboard, mark_signal_skip=not trade_placed)

        except KeyboardInterrupt:
            _stop_event.set()
            try:
                if 'tracker' in locals() and tracker is not None and hasattr(tracker, 'stop'):
                    tracker.stop()
            except Exception:
                pass
            _stop_shadow_mode()
            try:
                if _knowledge_brain is not None:
                    kb_stats = _knowledge_brain.get_stats()
                    log_msg(f"🧠 KB saved {kb_stats['n_keys']} keys", "trade")
            except Exception:
                pass
            dashboard.update(bot_running=False, bot_status="Stopped")
            try:
                if 'iq' in locals() and iq is not None and 'stats' in locals() and stats is not None:
                    final_bal = _get_balance(iq, default=0.0, name="final_balance")
                    stats.display_dashboard(final_bal)
            except Exception:
                pass
            sys.exit(0)
        except Exception as e:
            dashboard.update(bot_status="Error")
            log_msg(f"Error: {e}", "error")
            import traceback
            logging.error(traceback.format_exc())
            _stop_event.wait(5)
            try:
                if 'iq' in locals() and iq is not None:
                    still_connected = call_with_timeout(
                        iq.check_connect,
                        timeout=TIMEOUT_CHECK_CONNECT,
                        default=False,
                        name="reconnect_check",
                    )
                    if not still_connected:
                        from brokers.factory import create_broker as _cb_swap
                        _active_b = _new_broker or getattr(iq, "name", None) or get_broker_name() or "iq"
                        iq = connect_iq_with_heartbeat(
                            broker=_cb_swap(_active_b),
                            on_status=update_conn,
                            credentials=dashboard.get_credentials(),
                            credentials_provider=dashboard.get_credentials,
                            account_type=dashboard.get_account_type(),
                            account_type_provider=dashboard.get_account_type,
                        )
                        _iq_holder['iq'] = iq
                        if 'tracker' in locals() and tracker is not None:
                            tracker.broker = iq
                        if 'tick_tracker' in locals() and tick_tracker is not None:
                            tick_tracker.update_client(iq)
                        _invalidate_candle_cache()
                        _invalidate_connection_cache()
            except Exception:
                pass

#//////=====================================================
# CLEAN EOF INITIALIZER — Hợp nhất gọn nhẹ các helper & patch cần thiết
# ==============================================================================
import logging as _eof_log
from collections import deque as _eof_deque

_V910_PRICE_HIST = _eof_deque(maxlen=20)

def _v819_log(tag, msg, level="info"):
    try:
        log_msg(f"[PATCH] {tag} {msg}", level)
    except Exception:
        pass

def _v819_cont_should_keep(pattern_names, setup_stars, m5_zone_state="", has_aligned_edge=False):
    try:
        if int(setup_stars or 0) >= 4 or has_aligned_edge:
            return True
        m5s = str(m5_zone_state or "").upper()
        return ("BREAKOUT" in m5s or "RETEST" in m5s)
    except Exception:
        return False

def _v819_ai_veto_should_skip(ai_pwin, sim_pwin=50, kb_score=50, tick_score=50, setup_stars=0):
    try:
        return float(ai_pwin or 0) < 25.0
    except Exception:
        return True

def _v8_has_true_reversal(pattern_names):
    if not pattern_names:
        return False
    try:
        return any(
            str(n) in STRONG_TRUE_REVERSAL_PATTERNS and str(n) not in NO_VOTE_PATTERNS
            for n in pattern_names
        )
    except NameError:
        return False

def _v8_tight_box_filter(box_event, consensus_action, setup_stars):
    if not box_event or not isinstance(box_event, dict):
        return setup_stars, False, ""
    if str(box_event.get("event") or "").lower() != "breakout":
        return setup_stars, False, "tb_none"
    box_dir = str(box_event.get("direction") or "").lower()
    if box_dir not in ("call", "put"):
        return setup_stars, False, "tb_invalid"
    if box_dir != str(consensus_action or "").lower():
        return setup_stars, True, f"tb_breakout_{box_dir}_opposes_{consensus_action}"
    return min(4, setup_stars + 1), False, f"tb_breakout_{box_dir}_aligned(+1★)"

def _v814_combo_gate_check(agreeing_names, action, context):
    _kb = globals().get("_knowledge_brain")
    if _kb is None or len(agreeing_names) < 2 or not hasattr(_kb, "score_combo"):
        return False, 0.5, 0
    try:
        wr, n, conf = _kb.score_combo(agreeing_names, action, context)
        if n >= 30 and wr < 0.40 and conf >= 0.5:
            return True, wr, n
        return False, wr, n
    except Exception:
        return False, 0.5, 0

def _init_clean_eof_patches():
    # 1. Patch KnowledgeBrain combo tracking
    try:
        from trading.knowledge_brain import KnowledgeBrain as _KB
        if not getattr(_KB, "_v814_combo_patched", False):
            def observe_combo(self, combo_names, action, context, outcome, weight=1.0):
                if not combo_names or len(combo_names) < 2 or outcome not in ("win", "loss"):
                    return
                try:
                    combo_name = "COMBO:" + "+".join(sorted(combo_names))
                    with self._lock:
                        key = f"L2|live|{combo_name}|{action}"
                        entry = self.posterior.setdefault(key, {"alpha": 1.0, "beta": 1.0})
                        entry["alpha" if outcome == "win" else "beta"] += float(weight)
                        self._dirty = True
                    self._maybe_save()
                except Exception:
                    pass

            def score_combo(self, combo_names, action, context=None):
                if not combo_names or len(combo_names) < 2:
                    return 0.5, 0, 0.0
                try:
                    combo_name = "COMBO:" + "+".join(sorted(combo_names))
                    with self._lock:
                        entry = self.posterior.get(f"L2|live|{combo_name}|{action}")
                        if not entry:
                            return 0.5, 0, 0.0
                        a, b = float(entry.get("alpha", 1.0)), float(entry.get("beta", 1.0))
                    n = int(a + b - 2)
                    if n <= 0:
                        return 0.5, 0, 0.0
                    return a / (a + b), n, min(1.0, max(0.0, (n - 10) / 40.0))
                except Exception:
                    return 0.5, 0, 0.0

            _KB.observe_combo = observe_combo
            _KB.score_combo = score_combo
            _KB._v814_combo_patched = True
    except Exception as e:
        _eof_log.warning(f"[CLEAN-EOF] KB combo patch warn: {e}")

    # 2. Patch AI-META: <100 samples -> neutral 0.50, cho phép tự học khi >= 25 shadow
    try:
        from trading.ai_meta_labeler import AIMetaLabeler as _AML
        if hasattr(_AML, "predict_win_prob"):
            _orig_pw = _AML.predict_win_prob
            def _clean_pw(self, direction, features, *a, **kw):
                n = int(getattr(self, "trained_samples", 0) or 0)
                return 0.50 if n < 100 else _orig_pw(self, direction, features, *a, **kw)
            _AML.predict_win_prob = _clean_pw

        if hasattr(_AML, "predict_proba"):
            _orig_pp = _AML.predict_proba
            def _clean_pp(self, features, pattern_id=None, *a, **kw):
                n = int(getattr(self, "trained_samples", 0) or 0)
                return 0.50 if n < 100 else _orig_pp(self, features, pattern_id, *a, **kw)
            _AML.predict_proba = _clean_pp
    except Exception as e:
        _eof_log.warning(f"[CLEAN-EOF] AI-META patch warn: {e}")

    # 3. Preserve config keys intact
    _eof_log.info("[CLEAN-EOF] All legacy EOF patches consolidated cleanly.")

try:
    _init_clean_eof_patches()
except Exception:
    _eof_log.exception("[CLEAN-EOF] Init error")

if __name__ == "__main__":
    raise SystemExit(main())

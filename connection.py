# === [DEEP SOCKET/WS TIMEOUT GUARD] Ép timeout 15s cho mọi socket & websocket của iqoptionapi ===
import socket as _gsock
_gsock.setdefaulttimeout(15.0)
_orig_sock_init = _gsock.socket.__init__
def _guarded_sock_init(self, *args, **kwargs):
    _orig_sock_init(self, *args, **kwargs)
    try:
        if self.gettimeout() is None:
            self.settimeout(15.0)
    except Exception:
        pass
_gsock.socket.__init__ = _guarded_sock_init

try:
    import websocket as _gws
    _orig_ws_create = getattr(_gws, "create_connection", None)
    if callable(_orig_ws_create):
        def _guarded_ws_create(url, *args, **kwargs):
            kwargs.setdefault("timeout", 15.0)
            return _orig_ws_create(url, *args, **kwargs)
        _gws.create_connection = _guarded_ws_create
except Exception:
    pass

try:
    import requests as _greq
    _orig_sess_req = _greq.Session.request
    def _guarded_sess_req(self, method, url, *args, **kwargs):
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = 15.0
        return _orig_sess_req(self, method, url, *args, **kwargs)
    _greq.Session.request = _guarded_sess_req
except Exception:
    pass
# === END [DEEP SOCKET/WS TIMEOUT GUARD] ===

try:
    import websocket as _gws
    _orig_run_forever = _gws.WebSocketApp.run_forever
    def _guarded_run_forever(self, *args, **kwargs):
        kwargs.setdefault("ping_timeout", 10)
        kwargs.setdefault("ping_interval", 25)
        return _orig_run_forever(self, *args, **kwargs)
    _gws.WebSocketApp.run_forever = _guarded_run_forever
except Exception:
    pass


import socket
socket.setdefaulttimeout(15)
# core/connection.py — VERSION 7.0 (iqair)
"""
Module quản lý kết nối IQ Option qua iqair.
"""
import os
import time
import logging
from typing import Optional, Callable

from core.asset_guard import is_otc_asset
from core.network_utils import call_with_timeout
from iqair.api import IQOptionAPI
from iqair.client import IQOptionClient
from iqair import global_value
from iqair.http.login import Login
from iqair.http.logout import Logout

BROKER_API_HOST = "id-iqoption.com"
BROKER_AUTH_HOST = "auth.id-iqoption.com"


class _BrokerLogin(Login):
    def _post(self, data=None, headers=None):
        return self.api.send_http_request_v2(
            method="POST",
            url=f"https://{BROKER_AUTH_HOST}/api/v2/login",
            data=data,
            headers=headers,
        )


class _BrokerLogout(Logout):
    def _post(self, data=None, headers=None):
        return self.api.send_http_request_v2(
            method="POST",
            url=f"https://{BROKER_AUTH_HOST}/api/v1.0/logout",
            data=data,
            headers=headers,
        )


class _BrokerHostIQOptionAPI(IQOptionAPI):
    @property
    def login(self):
        return _BrokerLogin(self)

    @property
    def logout(self):
        return _BrokerLogout(self)

# Tắt log rác
logging.getLogger("iqair").setLevel(logging.WARNING)
logging.getLogger("websocket").setLevel(logging.CRITICAL)
logging.getLogger("urllib3").setLevel(logging.CRITICAL)


class _BrokerHostIQOptionClient(IQOptionClient):
    def get_turbo_binary_active_id(self, ticker):
        if is_otc_asset(ticker):
            raise ValueError(f"OTC assets are disabled: {ticker!r}")

        requested_ticker = str(ticker).strip().upper()
        active_data = call_with_timeout(
            self.get_all_init_v2,
            timeout=8,
            default=None,
            name="iq_active_symbol_lookup",
        )
        if not isinstance(active_data, dict):
            raise RuntimeError(
                f"Unable to validate regular-market symbol {ticker!r}; "
                "refusing static active-ID fallback."
            )

        for option in ("turbo", "binary"):
            section = active_data.get(option)
            if not isinstance(section, dict):
                continue
            actives = section.get("actives", {})
            if not isinstance(actives, dict):
                continue
            for active_id, active in actives.items():
                if not isinstance(active, dict):
                    continue
                candidates = (
                    active.get("ticker"),
                    str(active.get("name", "")).split(".")[-1],
                )
                if any(is_otc_asset(candidate) for candidate in candidates):
                    continue
                if any(
                    isinstance(candidate, str)
                    and candidate.strip().upper() == requested_ticker
                    for candidate in candidates
                ):
                    try:
                        return int(active_id)
                    except (TypeError, ValueError):
                        continue

        raise RuntimeError(
            f"No live regular-market active ID for {ticker!r}; "
            "refusing static active-ID fallback."
        )

    def connect(self):
        try:
            self.api.close()
        except Exception:
            pass

        self.api = _BrokerHostIQOptionAPI(BROKER_API_HOST, self.email, self.password)
        self.api.set_session(headers=self.SESSION_HEADER, cookies=self.SESSION_COOKIE)
        connected, reason = self.api.connect()
        if not connected:
            return False, reason

        self.re_subscribe_stream()
        _deadline_balance = time.time() + 15
        while global_value.balance_id is None:
            if time.time() > _deadline_balance:
                raise TimeoutError(
                    'Không nhận được balance_id sau 15 giây – '
                    'server không gửi sự kiện hoặc tài khoản bị hạn chế.'
                )
            time.sleep(0.05)

        user_id = self.get_user_id()
        self.position_change_all(
            "subscribeMessage", global_value.balance_id, user_id=user_id
        )
        self.order_changed_all("subscribeMessage", user_id=user_id)
        self.api.setOptions(1, True)
        return True, None


def _get_credentials() -> tuple[str, str]:
    """Lấy email/password từ env hoặc config.py."""
    env_email = os.environ.get("IQOPTION_EMAIL", "").strip()
    env_password = os.environ.get("IQOPTION_PASSWORD", "").strip()
    if env_email and env_password:
        return env_email, env_password

    try:
        import config
        cfg_email = getattr(config, "EMAIL", None)
        cfg_password = getattr(config, "PASSWORD", None)
        if cfg_email and cfg_password:
            masked = cfg_email[:3] + "***" + cfg_email[cfg_email.find("@"):] if "@" in cfg_email else cfg_email
            print(f"📧 Logging in with: {masked} (config.py)")
            return cfg_email, cfg_password
    except Exception as e:
        print(f"⚠️  Unable to read config.py: {e}")

    raise ValueError(
        "Missing EMAIL/PASSWORD. Set them in config.py or IQOPTION_EMAIL/IQOPTION_PASSWORD environment variables."
    )


def connect_iq(
    on_status: Optional[Callable[[str], None]] = None,
    credentials: Optional[tuple[str, str]] = None,
    credentials_provider: Optional[Callable[[], Optional[tuple[str, str]]]] = None,
    account_type: str = "PRACTICE",
    account_type_provider: Optional[Callable[[], str]] = None,
) -> IQOptionClient:
    """Kết nối iqair với retry vô hạn."""
    account_type = str(account_type).strip().upper()
    if account_type not in {"PRACTICE", "REAL"}:
        account_type = "PRACTICE"

    email, password = credentials or _get_credentials()

    def _notify(status):
        if on_status:
            try:
                on_status(status)
            except Exception:
                pass

    attempt = 0
    while True:
        attempt += 1
        if account_type_provider:
            account_type = account_type_provider()
        if credentials_provider:
            latest = credentials_provider()
            if latest:
                email, password = latest

        try:
            _notify("connecting")
            print(f"🔄 Connecting to IQ Option (attempt {attempt})...")

            iq = _BrokerHostIQOptionClient(email, password)
            check, reason = (socket.setdefaulttimeout(15), iq.connect())[1]

            if check:
                try:
                    iq.change_balance(account_type)
                    print(f"💼 Account: {account_type}")
                except Exception as e:
                    logging.warning(f"Unable to switch to {account_type}: {e}")

                print("✅ Connected.")
                logging.info("Connection successful.")

                _notify("connected")
                return iq

            print(f"❌ Connection failed: {reason}")
            logging.warning(f"Connection failed on attempt {attempt}: {reason}")
            _notify("failed")
            wait = min(5 * attempt, 60)
            print(f"   Retrying in {wait}s...")
            time.sleep(wait)

        except KeyboardInterrupt:
            raise
        except Exception as e:
            print(f"❌ Error: {type(e).__name__}: {e}")
            logging.error(f"Connection error on attempt {attempt}: {e}")
            _notify("error")
            wait = min(5 * attempt, 60)
            print(f"   Retrying in {wait}s...")
            time.sleep(wait)


def is_asset_available(iq, asset: str):
    """
    Kiểm tra asset mở hay không. Trả None nếu không xác định được.
    iqair có thể không hỗ trợ get_all_open_time → trả None (fallback: cứ trade thử).
    """
    try:
        if not hasattr(iq, 'get_all_open_time'):
            return None
        data = iq.get_all_open_time()
        if not isinstance(data, dict):
            return None
        found_any = False
        for section in ('turbo', 'binary', 'digital'):
            if section in data and asset in data[section]:
                is_open = data[section][asset].get('open')
                if isinstance(is_open, bool):
                    found_any = True
                    if is_open:
                        return True
        if found_any:
            if hasattr(iq, 'get_all_profit'):
                try:
                    profits = iq.get_all_profit()
                    if isinstance(profits, dict):
                        for opt in ('turbo', 'binary'):
                            p_val = profits.get(asset, {}).get(opt)
                            if isinstance(p_val, (int, float)) and p_val > 0:
                                return True
                except Exception:
                    pass
            return False
    except Exception as e:
        logging.debug(f"Unable to check asset {asset}: {e}")
    return None


def is_market_open(iq, asset: str = "EURUSD") -> bool:
    return is_asset_available(iq, asset) is True

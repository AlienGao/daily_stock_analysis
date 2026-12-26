# -*- coding: utf-8 -*-
"""
===================================
TushareFetcher - 备用数据源 1 (Priority 2)
===================================

数据来源：Tushare Pro API（挖地兔）
特点：需要 Token、有请求配额限制
优点：数据质量高、接口稳定

流控策略：
1. 实现"每分钟调用计数器"
2. 超过免费配额（80次/分）时，强制休眠到下一分钟
3. 使用 tenacity 实现指数退避重试
"""

import hashlib
import json as _json
import logging
import re
import threading
import time
from datetime import date, datetime, timedelta
from typing import Optional, Tuple, List, Dict, Any
from urllib.parse import urlsplit

import pandas as pd
import requests
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log,
)

from .base import BaseFetcher, DataFetchError, RateLimitError, STANDARD_COLUMNS,is_bse_code, is_st_stock, is_kc_cy_stock, normalize_stock_code, _is_hk_market
from .realtime_types import (
    UnifiedRealtimeQuote,
    ChipDistribution,
    safe_float,
    safe_int,
    chip_unavailable,
    chip_error_code,
)

# Tushare report_rc 评级英文→中文映射
_RATING_CN_MAP: Dict[str, str] = {
    "buy": "买入",
    "overweight": "增持",
    "neutral": "中性",
    "underweight": "减持",
    "sell": "卖出",
    "outperform": "跑赢大市",
    "underperform": "跑输大市",
    "hold": "持有",
    "accumulate": "收集",
    "reduce": "降低",
    "strong buy": "强烈买入",
    "strong sell": "强烈卖出",
    "market perform": "市场同步",
    "market outperform": "跑赢市场",
    "market underperform": "跑输市场",
    "equalweight": "标配",
    "over weight": "超配",
    "under weight": "低配",
}


def _translate_rating(rating: str) -> str:
    """将 Tushare 英文评级转为中文，无法识别时原样返回。"""
    if not rating:
        return ""
    key = rating.strip().lower()
    return _RATING_CN_MAP.get(key, rating)


from src.config import get_config
from src.core.trading_calendar import get_effective_trading_date
import os
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)


# ETF code prefixes by exchange
# Shanghai: 51xxxx, 52xxxx, 56xxxx, 58xxxx
# Shenzhen: 15xxxx, 16xxxx, 18xxxx
_ETF_SH_PREFIXES = ('51', '52', '56', '58')
_ETF_SZ_PREFIXES = ('15', '16', '18')
_ETF_ALL_PREFIXES = _ETF_SH_PREFIXES + _ETF_SZ_PREFIXES


def _is_etf_code(stock_code: str) -> bool:
    """
    Check if the code is an ETF fund code.

    ETF code ranges:
    - Shanghai ETF: 51xxxx, 52xxxx, 56xxxx, 58xxxx
    - Shenzhen ETF: 15xxxx, 16xxxx, 18xxxx
    """
    code = normalize_stock_code(stock_code)
    return code.startswith(_ETF_ALL_PREFIXES) and len(code) == 6


def _is_us_code(stock_code: str) -> bool:
    """
    判断代码是否为美股
    
    美股代码规则：
    - 1-5个大写字母，如 'AAPL', 'TSLA'
    - 可能包含 '.'，如 'BRK.B'
    """
    code = stock_code.strip().upper()
    return bool(re.match(r'^[A-Z]{1,5}(\.[A-Z])?$', code))


def _resolve_tushare_http_url() -> Optional[str]:
    """读取 ``TUSHARE_HTTP_URL`` 环境变量并做基本校验。

    - 留空 / 仅空白 / 未设置 → 返回 ``None``，调用方继续走官方默认地址。
    - 设置则去掉首尾空白后返回，并校验必须是 ``http://`` 或 ``https://`` 前缀，
      避免有人误填成纯主机名（如 ``api.tushare.pro``）导致 ``requests`` 把它
      当成相对路径请求失败。
    """
    raw = os.getenv("TUSHARE_HTTP_URL")
    if not raw:
        return None
    url = raw.strip()
    if not url:
        return None
    if not (url.startswith("http://") or url.startswith("https://")):
        raise ValueError(
            "TUSHARE_HTTP_URL 必须以 http:// 或 https:// 开头，"
            f"当前值为 {url!r}"
        )
    return url


_DEFAULT_TUSHARE_PRO_URL = "http://api.tushare.pro"
TUSHARE_PERMISSION_COOLDOWN_SECONDS = 6 * 3600

# Frequency / rate-limit phrases MUST be checked before permission phrases,
# because Tushare's rate-limit message ("抱歉，您每分钟最多访问该接口80次，权限的具体详情访问...")
# also contains the substring "权限".
_RATE_LIMIT_PATTERNS = (
    "每分钟最多访问",
    "每天最多访问",
    "每小时最多访问",
    "每秒最多访问",
    "访问频次",
    "访问频率",
    "调用频次",
    "调用频率",
    "请求过于频繁",
    "超过限制",
    "too many requests",
    "rate limit",
    "rate_limit",
    "quota",
    "配额",
)

_PERMISSION_DENIED_PATTERNS = (
    "没有访问该接口的权限",
    "没有接口访问权限",
    "无接口访问权限",
    "没有该接口的访问权限",
    "暂无访问权限",
    "无访问权限",
    "没有访问权限",
    "权限不足",
    "没有权限",
    "积分不足",
    "所需积分",
    "请先积累积分",
    "您的token不对",
    "无效的token",
    "token无效",
    "token不对",
    "permission denied",
    "insufficient points",
    "unauthorized api",
    "invalid token",
)

_PERMISSION_DENIED_CODES = frozenset({40101, 40203})

_GLOBAL_DENIED_TUSHARE_APIS: Dict[Tuple[str, str, str], Tuple[float, str]] = {}
_GLOBAL_DENIED_LOCK = threading.RLock()


class TusharePermissionError(DataFetchError):
    """Raised when a Tushare Pro endpoint is unauthorized or lacks required points."""

    def __init__(
        self,
        api_name: str,
        raw_message: str,
        *,
        code: Optional[int] = None,
    ) -> None:
        self.api_name = str(api_name or "").strip() or "unknown"
        self.raw_message = " ".join(str(raw_message or "").split())
        self.tushare_code = code
        super().__init__(
            f"Tushare 接口 [{self.api_name}] 无访问权限或积分不足: {self.raw_message}"
        )


def is_tushare_rate_limit_message(message: str) -> bool:
    """Return True when a Tushare error string indicates call-frequency or quota throttling."""
    lowered = str(message or "").strip().lower()
    if not lowered:
        return False
    if any(pattern in lowered for pattern in _RATE_LIMIT_PATTERNS):
        return True
    if any(pattern in lowered for pattern in _PERMISSION_DENIED_PATTERNS):
        return False
    return "limit" in lowered


def is_tushare_permission_message(message: str, *, code: Optional[int] = None) -> bool:
    """Return True when a Tushare response indicates missing endpoint permission or points."""
    text = str(message or "").strip()
    if text and any(pattern in text.lower() for pattern in _RATE_LIMIT_PATTERNS):
        return False
    if code in _PERMISSION_DENIED_CODES:
        return True
    lowered = text.lower()
    if not lowered:
        return False
    return any(pattern in lowered for pattern in _PERMISSION_DENIED_PATTERNS)


def is_tushare_permission_error(exc: BaseException) -> bool:
    """Return True when ``exc`` represents a non-retryable Tushare permission/points error."""
    if isinstance(exc, TusharePermissionError):
        return True
    if isinstance(exc, RateLimitError):
        return False
    code = getattr(exc, "tushare_code", None)
    return is_tushare_permission_message(str(exc), code=code)


def is_tushare_rate_limit_error(exc: BaseException) -> bool:
    """Return True when ``exc`` represents a Tushare call-frequency or quota limit error."""
    if isinstance(exc, RateLimitError):
        return True
    if is_tushare_permission_error(exc):
        return False
    return is_tushare_rate_limit_message(str(exc))


def _build_tushare_token_scope(
    token: Optional[str],
    api_url: Optional[str] = None,
) -> Optional[Tuple[str, str]]:
    """Build a non-sensitive ``(normalized_url, token_hash_prefix)`` scope key."""
    cleaned_token = str(token or "").strip()
    if not cleaned_token:
        return None
    normalized_url = (api_url or _DEFAULT_TUSHARE_PRO_URL).strip()
    try:
        url_parts = urlsplit(normalized_url)
    except ValueError:
        # Scope lookup must not block fallback on malformed gateway addresses.
        # Keep an opaque key and let the request path report the invalid URL.
        pass
    else:
        # Only scheme/host are case-insensitive; gateway routes and credentials are not.
        userinfo, separator, host_port = url_parts.netloc.rpartition("@")
        normalized_url = url_parts._replace(
            scheme=url_parts.scheme.lower(),
            netloc=f"{userinfo}{separator}{host_port.lower()}",
        ).geturl()
    digest = hashlib.sha256(cleaned_token.encode("utf-8")).hexdigest()[:16]
    return (normalized_url, digest)


def get_denied_tushare_api_reason(
    token_scope: Optional[Tuple[str, str]],
    api_name: str,
) -> Optional[str]:
    """Return cached denial reason if ``(token_scope, api_name)`` is still cooling down."""
    if token_scope is None or not api_name:
        return None
    key = (token_scope[0], token_scope[1], api_name)
    now = time.monotonic()
    with _GLOBAL_DENIED_LOCK:
        entry = _GLOBAL_DENIED_TUSHARE_APIS.get(key)
        if entry is None:
            return None
        expires_at, reason = entry
        if expires_at <= now:
            _GLOBAL_DENIED_TUSHARE_APIS.pop(key, None)
            return None
        return reason


def record_denied_tushare_api(
    token_scope: Optional[Tuple[str, str]],
    api_name: str,
    reason: str,
    *,
    cooldown_seconds: float = TUSHARE_PERMISSION_COOLDOWN_SECONDS,
) -> bool:
    """Record a denied Tushare endpoint for ``token_scope``; return True if newly recorded."""
    if token_scope is None or not api_name:
        return True
    key = (token_scope[0], token_scope[1], api_name)
    now = time.monotonic()
    expires_at = now + max(float(cooldown_seconds), 1.0)
    cleaned_reason = " ".join(str(reason or "").split())
    with _GLOBAL_DENIED_LOCK:
        existing = _GLOBAL_DENIED_TUSHARE_APIS.get(key)
        newly_recorded = existing is None or existing[0] <= now
        _GLOBAL_DENIED_TUSHARE_APIS[key] = (expires_at, cleaned_reason)
    return newly_recorded


def reset_tushare_permission_cache() -> None:
    """Clear process-wide Tushare permission circuit-breaker state (for tests/diagnostics)."""
    with _GLOBAL_DENIED_LOCK:
        _GLOBAL_DENIED_TUSHARE_APIS.clear()


class _TushareHttpClient:
    """Lightweight Tushare Pro client that does not require the tushare SDK."""

    def __init__(self, token: str, timeout: int = 30, api_url: str = _DEFAULT_TUSHARE_PRO_URL) -> None:
        self._token = token
        self._timeout = timeout
        self._api_url = api_url

    def query(self, api_name: str, fields: str = "", **kwargs) -> pd.DataFrame:
        req_params = {
            "api_name": api_name,
            "token": self._token,
            "params": kwargs,
            "fields": fields,
        }
        res = requests.post(self._api_url, json=req_params, timeout=self._timeout)
        if res.status_code != 200:
            raise DataFetchError(f"Tushare API HTTP {res.status_code}")

        result = _json.loads(res.text)
        code = result.get("code")
        if code != 0:
            msg = str(result.get("msg") or f"Tushare API error code {code}")
            try:
                numeric_code = int(code) if code is not None else None
            except (TypeError, ValueError):
                numeric_code = None
            if is_tushare_permission_message(msg, code=numeric_code):
                raise TusharePermissionError(api_name, msg, code=numeric_code)
            if is_tushare_rate_limit_message(msg):
                raise RateLimitError(msg)
            err = DataFetchError(msg)
            err.tushare_code = numeric_code
            raise err

        data = result.get("data") or {}
        columns = data.get("fields") or []
        items = data.get("items") or []
        return pd.DataFrame(items, columns=columns)

    def __getattr__(self, api_name: str):
        if api_name.startswith("_"):
            raise AttributeError(api_name)

        def caller(**kwargs) -> pd.DataFrame:
            return self.query(api_name, **kwargs)

        return caller


class TushareFetcher(BaseFetcher):
    """
    Tushare Pro 数据源实现
    
    优先级：2
    数据来源：Tushare Pro API
    
    关键策略：
    - 每分钟调用计数器，防止超出配额
    - 超过 80 次/分钟时强制等待
    - 失败后指数退避重试
    
    配额说明（Tushare 免费用户）：
    - 每分钟最多 80 次请求
    - 每天最多 500 次请求
    """
    
    name = "TushareFetcher"
    priority = int(os.getenv("TUSHARE_PRIORITY", "2"))  # 默认优先级，会在 __init__ 中根据配置动态调整

    _instance: Optional["TushareFetcher"] = None

    @classmethod
    def get_instance(cls) -> "TushareFetcher":
        """获取全局单例，首次调用时初始化并验证 Token。"""
        if cls._instance is None:
            cls._instance = cls()
            logger.info("TushareFetcher 单例已创建")
        return cls._instance

    def __init__(self, rate_limit_per_minute: int = None):
        """
        初始化 TushareFetcher

        Args:
            rate_limit_per_minute: 每分钟最大请求数，默认从 TUSHARE_RATE_LIMIT 环境变量读取（未设置时 500）
        """
        if rate_limit_per_minute is None:
            rate_limit_per_minute = int(os.getenv("TUSHARE_RATE_LIMIT", "500"))
        self.rate_limit_per_minute = int(rate_limit_per_minute)
        self._call_count = 0  # 当前分钟内的调用次数
        self._minute_start: Optional[float] = None  # 当前计数周期开始时间
        self._api: Optional[object] = None  # Tushare API 实例
        self.date_list: Optional[List[str]] = None  # 交易日列表缓存（倒序，最新日期在前）
        self._date_list_end: Optional[str] = None  # 缓存对应的截止日期，用于跨日刷新
        self._denied_apis: Dict[str, Tuple[float, str]] = {}
        self._denied_lock = threading.RLock()
        self._token_scope: Optional[Tuple[str, str]] = None
        self.last_error: Optional[str] = None
        self._permission_cooldown_seconds: float = float(TUSHARE_PERMISSION_COOLDOWN_SECONDS)

        # 尝试初始化 API
        self._init_api()

        # 根据 API 初始化结果动态调整优先级
        self.priority = self._determine_priority()
    
    def _init_api(self) -> None:
        """
        初始化 Tushare API

        如果 Token 未配置，此数据源将不可用。
        这里直接使用内置 HTTP client，避免运行时强依赖 tushare SDK，
        从而减少 Docker / PyInstaller / 多虚拟环境场景下因缺包导致的初始化失败。
        """
        config = get_config()

        if not config.tushare_token:
            logger.warning("Tushare Token is not configured; this data source is unavailable")
            return

        try:
            self._api = self._build_api_client(config.tushare_token)
            logger.info("Tushare API initialized successfully")
        except Exception as e:
            logger.error(f"Tushare API initialization failed: {e}")
            self._api = None

    def _build_api_client(self, token: str) -> _TushareHttpClient:
        """
        Build a lightweight Tushare Pro client over direct HTTP requests.

        The project already normalizes all Pro calls through the same request
        contract, so we do not need the official tushare SDK during runtime.

        支持通过 ``TUSHARE_HTTP_URL`` 环境变量将请求指向自建或第三方兼容
        端点，便于在网络无法直达 ``api.tushare.pro`` 时切换镜像/网关。
        留空或不设置则保持官方默认地址，行为与历史版本完全一致。
        """
        api_url = _resolve_tushare_http_url()
        if api_url:
            logger.info("Tushare using custom endpoint URL: %s", api_url)
            client = _TushareHttpClient(token=token, api_url=api_url)
        else:
            client = _TushareHttpClient(token=token)
        self._token_scope = _build_tushare_token_scope(token, api_url)
        logger.debug("Tushare API client configured for direct HTTP calls")
        return client

    def _determine_priority(self) -> int:
        """
        根据 Token 配置和 API 初始化状态确定优先级

        策略：
        - Token 配置且 API 初始化成功：优先级 -1（绝对最高，优于 efinance）
        - 其他情况：优先级 2（默认）

        Returns:
            优先级数字（0=最高，数字越大优先级越低）
        """
        config = get_config()

        if config.tushare_token and self._api is not None:
            # Token 配置且 API 初始化成功，提升为最高优先级
            logger.info(
                "✅ TUSHARE_TOKEN detected and API initialized; "
                "Tushare data source priority elevated to highest (Priority -1)"
            )
            return -1

        # Token 未配置或 API 初始化失败，保持默认优先级
        return 2

    def is_available(self) -> bool:
        """
        检查数据源是否可用

        Returns:
            True 表示可用，False 表示不可用
        """
        return self._api is not None

    def is_available_for_request(self, capability: str = "") -> bool:
        """Return request-time capability availability without premature whole-provider lockout."""
        if not self.is_available():
            return False
        if capability == "stock_list":
            return not self.is_api_denied("stock_basic")
        if capability == "daily_data":
            return not (
                self.is_api_denied("daily")
                and self.is_api_denied("fund_daily")
                and self.is_api_denied("hk_daily")
            )
        if capability == "stock_name":
            return not (
                self.is_api_denied("stock_basic")
                and self.is_api_denied("fund_basic")
                and self.is_api_denied("hk_basic")
            )
        return True

    def _ensure_permission_state(self) -> None:
        if not hasattr(self, "_denied_apis") or self._denied_apis is None:
            self._denied_apis = {}
        if not hasattr(self, "_denied_lock") or self._denied_lock is None:
            self._denied_lock = threading.RLock()
        if not hasattr(self, "_token_scope"):
            self._token_scope = None
        if not hasattr(self, "_permission_cooldown_seconds"):
            self._permission_cooldown_seconds = float(TUSHARE_PERMISSION_COOLDOWN_SECONDS)

    def _get_api_denied_reason(self, api_name: str) -> Optional[str]:
        self._ensure_permission_state()
        now = time.monotonic()
        with self._denied_lock:
            entry = self._denied_apis.get(api_name)
            if entry is not None:
                expires_at, reason = entry
                if expires_at > now:
                    return reason
                self._denied_apis.pop(api_name, None)
        return get_denied_tushare_api_reason(self._token_scope, api_name)

    def is_api_denied(self, api_name: str) -> bool:
        """Return True if ``api_name`` is currently in permission-denied cooldown."""
        return self._get_api_denied_reason(api_name) is not None

    def _mark_api_denied(self, api_name: str, reason: str) -> bool:
        self._ensure_permission_state()
        now = time.monotonic()
        cooldown = max(float(self._permission_cooldown_seconds), 1.0)
        expires_at = now + cooldown
        cleaned_reason = " ".join(str(reason or "").split())
        with self._denied_lock:
            existing = self._denied_apis.get(api_name)
            newly_local = existing is None or existing[0] <= now
            self._denied_apis[api_name] = (expires_at, cleaned_reason)
        if self._token_scope is not None:
            return record_denied_tushare_api(
                self._token_scope,
                api_name,
                cleaned_reason,
                cooldown_seconds=cooldown,
            )
        return newly_local

    def _invoke_pro_api(self, method_name: str, **kwargs) -> pd.DataFrame:
        """Execute a Tushare Pro endpoint with pre-rate-limit permission circuit-breaking."""
        if self._api is None:
            raise DataFetchError("Tushare API 未初始化，请检查 Token 配置")

        denied_reason = self._get_api_denied_reason(method_name)
        if denied_reason is not None:
            logger.debug(
                "[Tushare] API %s is circuit-broken due to insufficient permissions/points, "
                "switching to fallback source: %s",
                method_name,
                denied_reason,
            )
            raise TusharePermissionError(method_name, denied_reason)

        self._check_rate_limit()
        method = getattr(self._api, method_name)
        try:
            return method(**kwargs)
        except Exception as exc:
            if is_tushare_permission_error(exc):
                raw_msg = getattr(exc, "raw_message", None) or str(exc)
                newly_denied = self._mark_api_denied(method_name, raw_msg)
                self.last_error = f"permission_denied:{method_name}: {' '.join(str(raw_msg).split())}"
                if newly_denied:
                    cooldown_min = max(int(round(self._permission_cooldown_seconds / 60.0)), 1)
                    logger.warning(
                        "[Tushare] API %s lacks permission or points; circuit-broken and "
                        "falling back to backup source (cooldown %d min): %s",
                        method_name,
                        cooldown_min,
                        raw_msg,
                    )
                if isinstance(exc, TusharePermissionError):
                    raise
                raise TusharePermissionError(
                    method_name,
                    raw_msg,
                    code=getattr(exc, "tushare_code", None),
                ) from exc
            raise

    def _check_rate_limit(self) -> None:
        """
        检查并执行速率限制
        
        流控策略：
        1. 检查是否进入新的一分钟
        2. 如果是，重置计数器
        3. 如果当前分钟调用次数超过限制，强制休眠
        """
        current_time = time.time()
        
        # 检查是否需要重置计数器（新的一分钟）
        if self._minute_start is None:
            self._minute_start = current_time
            self._call_count = 0
        elif current_time - self._minute_start >= 60:
            # 已经过了一分钟，重置计数器
            self._minute_start = current_time
            self._call_count = 0
            logger.debug("Rate limit counter reset")
        
        # 检查是否超过配额
        if self._call_count >= self.rate_limit_per_minute:
            # 计算需要等待的时间（到下一分钟）
            elapsed = current_time - self._minute_start
            sleep_time = max(0, 60 - elapsed) + 1  # +1 秒缓冲
            
            logger.warning(
                f"Tushare rate limit reached ({self._call_count}/{self.rate_limit_per_minute} calls/min), "
                f"waiting {sleep_time:.1f}s..."
            )
            
            time.sleep(sleep_time)
            
            # 重置计数器
            self._minute_start = time.time()
            self._call_count = 0
        
        # 增加调用计数
        self._call_count += 1
        logger.debug(f"Tushare calls in current minute: {self._call_count}/{self.rate_limit_per_minute}")

    def _call_api_with_rate_limit(self, method_name: str, **kwargs) -> pd.DataFrame:
        """统一通过权限熔断与速率限制包装 Tushare API 调用。"""
        return self._invoke_pro_api(method_name, **kwargs)

    def _get_china_now(self) -> datetime:
        """返回上海时区当前时间，方便测试覆盖跨日刷新逻辑。"""
        return datetime.now(ZoneInfo("Asia/Shanghai"))

    def _get_trade_dates(self, end_date: Optional[str] = None, start_date: Optional[str] = None) -> List[str]:
        """按自然日刷新交易日历缓存，避免服务跨日后继续复用旧日历。"""
        if self._api is None or self.is_api_denied("trade_cal"):
            return []

        china_now = self._get_china_now()
        requested_end_date = end_date or china_now.strftime("%Y%m%d")

        if self.date_list is not None and self._date_list_end == requested_end_date:
            return self.date_list

        start_date = start_date or (china_now - timedelta(days=20)).strftime("%Y%m%d")
        try:
            df_cal = self._call_api_with_rate_limit(
                "trade_cal",
                exchange="SSE",
                start_date=start_date,
                end_date=requested_end_date,
            )
        except TusharePermissionError:
            return []

        if df_cal is None or not hasattr(df_cal, "empty") or isinstance(df_cal, pd.DataFrame) is False:
            return []
        if df_cal.empty or "cal_date" not in df_cal.columns or "is_open" not in df_cal.columns:
            logger.warning("[Tushare] trade_cal returned empty, unable to update trade calendar cache")
            self.date_list = []
            self._date_list_end = requested_end_date
            return self.date_list

        trade_dates = sorted(
            df_cal[df_cal["is_open"] == 1]["cal_date"].astype(str).tolist(),
            reverse=True,
        )
        self.date_list = trade_dates
        self._date_list_end = requested_end_date
        return trade_dates

    def _resolve_expected_cn_index_date(self, china_now: datetime) -> Optional[date]:
        """Resolve latest expected CN trading date, or None when calendars lack coverage."""
        import src.core.trading_calendar as tc

        if getattr(tc, "_XCALS_AVAILABLE", False) and getattr(tc, "xcals", None) is not None:
            ex = tc.MARKET_EXCHANGE.get("cn")
            if ex:
                try:
                    cal = tc.xcals.get_calendar(ex)
                    first_session = cal.first_session.date()
                    last_session = cal.last_session.date()
                    if first_session <= china_now.date() <= last_session:
                        return get_effective_trading_date("cn", current_time=china_now)
                except Exception as e:
                    logger.debug("[Tushare] Failed to check CN trading calendar coverage: %s", e)

        try:
            current_date = china_now.strftime("%Y%m%d")
            current_clock = china_now.strftime("%H:%M")
            trade_dates = self._get_trade_dates(current_date)
        except Exception:
            return None

        if not isinstance(trade_dates, list) or not trade_dates:
            return None

        use_today = current_date not in trade_dates or current_clock >= "15:00"
        picked = self._pick_trade_date(trade_dates, use_today=use_today)
        if not isinstance(picked, str):
            return None
        try:
            return datetime.strptime(picked.strip().replace("-", "")[:8], "%Y%m%d").date()
        except ValueError:
            return None

    @staticmethod
    def _pick_trade_date(trade_dates: List[str], use_today: bool) -> Optional[str]:
        """根据可用交易日列表选择当天或前一交易日。"""
        if not trade_dates:
            return None
        if use_today or len(trade_dates) == 1:
            return trade_dates[0]
        return trade_dates[1]

    @staticmethod
    def _detect_exchange_hint(stock_code: str) -> Optional[str]:
        """Return SH/SZ/BJ when the raw user input carries an explicit exchange hint."""
        upper = (stock_code or "").strip().upper()
        if upper.startswith(("SH", "SS")) or upper.endswith((".SH", ".SS")):
            return "SH"
        if upper.startswith("SZ") or upper.endswith(".SZ"):
            return "SZ"
        if upper.startswith("BJ") or upper.endswith(".BJ"):
            return "BJ"
        return None

    @classmethod
    def _get_legacy_realtime_symbol(cls, stock_code: str) -> str:
        """Build the legacy tushare symbol while preserving explicit SH/SZ hints."""
        code = normalize_stock_code(stock_code)
        exchange_hint = cls._detect_exchange_hint(stock_code)

        if code == '000001' and exchange_hint == 'SH':
            return 'sh000001'
        if code == '399001':
            return 'sz399001'
        if code == '399006':
            return 'sz399006'
        if code == '000300':
            return 'sh000300'
        if is_bse_code(code):
            return f"bj{code}"
        return code
    
    def _convert_stock_code(self, stock_code: str) -> str:
        """
        转换 A 股 / ETF / 北交所等为 Tushare ts_code（不含港股逻辑）。

        Tushare 要求的格式示例：
        - 沪市股票：600519.SH
        - 深市股票：000001.SZ
        - 沪市 ETF：510050.SH
        - 深市 ETF：159919.SZ

        Args:
            stock_code: 原始代码，如 '600519', '000001', '563230'

        Returns:
            Tushare 格式代码，如 '600519.SH', '000001.SZ'
        """
        raw_code = stock_code.strip()
        
        # Already has suffix.
        if '.' in raw_code:
            upper = raw_code.upper()
            code = normalize_stock_code(raw_code)
            exchange_hint = self._detect_exchange_hint(raw_code)
            if exchange_hint in ("SH", "SZ", "BJ") and code.isdigit():
                return f"{code}.{exchange_hint}"

            ts_code = upper
            if ts_code.endswith('.SS'):
                return f"{ts_code[:-3]}.SH"
            return ts_code

        if _is_us_code(raw_code):
            raise DataFetchError(f"TushareFetcher 不支持美股 {raw_code}，请使用 AkshareFetcher 或 YfinanceFetcher")

        if _is_hk_market(raw_code):
            #raise DataFetchError(f"TushareFetcher 不支持港股 {raw_code}，请使用 AkshareFetcher")
            return normalize_stock_code(raw_code)

        code = normalize_stock_code(raw_code)
        exchange_hint = self._detect_exchange_hint(raw_code)

        if exchange_hint == "SH":
            return f"{code}.SH"
        if exchange_hint == "SZ":
            return f"{code}.SZ"
        if exchange_hint == "BJ":
            return f"{code}.BJ"

        # ETF: determine exchange by prefix
        if code.startswith(_ETF_SH_PREFIXES) and len(code) == 6:
            return f"{code}.SH"
        if code.startswith(_ETF_SZ_PREFIXES) and len(code) == 6:
            return f"{code}.SZ"
        
        # BSE (Beijing Stock Exchange): 8xxxxx, 4xxxxx, 920xxx
        if is_bse_code(code):
            return f"{code}.BJ"
        
        # Regular stocks
        # Shanghai: 600-609xxx (main board), 688xxx (STAR Market)
        # Shenzhen: 000-004xxx (main board), 300xxx (ChiNext)
        if code.startswith(('600', '601', '602', '603', '604', '605', '606', '607', '608', '609', '688', '689')):
            return f"{code}.SH"
        elif code.startswith(('000', '001', '002', '003', '300', '301')):
            return f"{code}.SZ"
        else:
            logger.warning(f"Unable to determine market for stock {code}, defaulting to SZ")
            return f"{code}.SZ"

    def _convert_hk_stock_code_for_tushare(self, stock_code: str) -> str:
        """
        将用户输入转为 Tushare Pro 接口所需的 ts_code（含港股 nnnnn.HK）。

        - 非港股：委托 _convert_stock_code（A 股 / ETF / 北交所等）。
        - 港股：从 HK00700、00700、00700.HK 等形式归一为 5 位数字 + .HK。
        """
        raw_code = stock_code.strip()
        if _is_hk_market(raw_code):
            if "." in raw_code:
                ts_code = raw_code.upper()
                if ts_code.endswith(".SS"):
                    return f"{ts_code[:-3]}.SH"
                if ts_code.endswith(".HK"):
                    return ts_code
            digits = re.sub(r"\D", "", raw_code)
            if not digits:
                raise DataFetchError(f"无法识别港股代码 {raw_code}")
            code = digits[-5:].rjust(5, "0")
            return f"{code}.HK"
        return self._convert_stock_code(stock_code)

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type((ConnectionError, TimeoutError)),
        before_sleep=before_sleep_log(logger, logging.WARNING),
    )
    def _fetch_raw_data(self, stock_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        """
        从 Tushare 获取原始数据
        
        根据代码类型选择不同接口：
        - 普通股票：daily()
        - ETF 基金：fund_daily()
        
        流程：
        1. 检查 API 是否可用
        2. 检查是否为美股（不支持）
        3. 执行速率限制检查
        4. 转换股票代码格式
        5. 根据代码类型选择接口并调用
        """
        if self._api is None:
            raise DataFetchError("Tushare API 未初始化，请检查 Token 配置")
        
        # US stocks not supported
        if _is_us_code(stock_code):
            raise DataFetchError(f"TushareFetcher 不支持美股 {stock_code}，请使用 AkshareFetcher 或 YfinanceFetcher")
        
        is_hk = _is_hk_market(stock_code)
         # 判断是否为 ETF / 港股，以选择不同接口
        is_etf = _is_etf_code(stock_code)
        if is_hk:
            ts_code = self._convert_hk_stock_code_for_tushare(stock_code)
            api_name = "hk_daily"
        else:
            ts_code = self._convert_stock_code(stock_code)
            api_name = "fund_daily" if is_etf else "daily"
        
        # Convert date format (Tushare requires YYYYMMDD)
        ts_start = start_date.replace('-', '')
        ts_end = end_date.replace('-', '')

        logger.debug(f"Calling Tushare {api_name}({ts_code}, {ts_start}, {ts_end})")
        
        try:
            return self._invoke_pro_api(
                api_name,
                ts_code=ts_code,
                start_date=ts_start,
                end_date=ts_end,
            )
        except TusharePermissionError:
            raise
        except Exception as e:
            if is_tushare_rate_limit_error(e):
                logger.warning(f"Tushare quota may be exceeded: {e}")
                raise RateLimitError(f"Tushare 配额超限: {e}") from e

            raise DataFetchError(f"Tushare 获取数据失败: {e}") from e
    
    def fetch_rt_hk_k(self, ts_code: Optional[str] = None) -> List[Dict[str, Any]]:
        """获取港股实时日 K 快照 (Tushare rt_hk_k)。"""
        if self._api is None:
            logger.warning("[Tushare] rt_hk_k 跳过: API 未初始化")
            return []

        self._check_rate_limit()
        params: Dict[str, Any] = {}
        if ts_code:
            params["ts_code"] = self._convert_hk_stock_code_for_tushare(ts_code)

        try:
            df = self._api.rt_hk_k(**params)
        except Exception as exc:
            logger.warning("[Tushare] rt_hk_k 调用失败: %s", exc)
            return []

        if df is None or df.empty:
            return []

        rows: List[Dict[str, Any]] = []
        for _, row in df.iterrows():
            raw_code = str(row.get("ts_code", "")).strip()
            if not raw_code:
                continue
            digits = raw_code.split(".")[0]
            hk_code = digits[-5:].rjust(5, "0")
            rows.append({
                "hk_code": hk_code,
                "ts_code": raw_code,
                "name": row.get("name"),
                "open": row.get("open"),
                "high": row.get("high"),
                "low": row.get("low"),
                "close": row.get("close"),
                "pre_close": row.get("pre_close"),
                "volume": row.get("vol") if "vol" in df.columns else row.get("volume"),
                "amount": row.get("amount"),
                "pct_change": row.get("pct_chg") if "pct_chg" in df.columns else row.get("pct_change"),
            })
        logger.info("[Tushare] rt_hk_k 返回 %d 条", len(rows))
        return rows

    def _normalize_data(self, df: pd.DataFrame, stock_code: str) -> pd.DataFrame:
        """
        标准化 Tushare 数据
        
        Tushare daily / fund_daily 返回的列名：
        ts_code, trade_date, open, high, low, close, pre_close, change, pct_chg, vol, amount
        
        需要映射到标准列名：
        date, open, high, low, close, volume, amount, pct_chg

        单位缩放仅适用于 A 股（及 ETF 等使用同一套单位的接口）：
        - vol 按「手」计，乘以 100 转为「股」
        - amount 按「千元」计，乘以 1000 转为「元」

        港股 hk_daily 返回的 vol / amount 已是可直接使用的量级，不做上述缩放。
        """
        df = df.copy()
        is_hk = _is_hk_market(stock_code)

        # 列名映射
        column_mapping = {
            'trade_date': 'date',
            'vol': 'volume',
            # open, high, low, close, amount, pct_chg 列名相同
        }
        
        df = df.rename(columns=column_mapping)
        
        # 转换日期格式（YYYYMMDD -> YYYY-MM-DD）
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date'], format='%Y%m%d')
        
        # 成交量 / 成交额：仅 A 股类接口做单位换算（港股 hk_daily 不换算）
        if 'volume' in df.columns and not is_hk:
            df['volume'] = df['volume'] * 100
        
        if 'amount' in df.columns and not is_hk:
            df['amount'] = df['amount'] * 1000
        
        # 添加股票代码列
        df['code'] = stock_code
        
        # 只保留需要的列
        keep_cols = ['code'] + STANDARD_COLUMNS
        existing_cols = [col for col in keep_cols if col in df.columns]
        df = df[existing_cols]
        df.attrs['price_adjustment'] = 'unadjusted'
        
        return df

    def get_stock_name(self, stock_code: str) -> Optional[str]:
        """
        获取股票名称
        
        使用 Tushare 的 stock_basic 接口获取股票基本信息
        
        Args:
            stock_code: 股票代码
            
        Returns:
            股票名称，失败返回 None
        """
        if self._api is None:
            logger.warning("Tushare API not initialized, cannot fetch stock name")
            return None

        # 检查缓存
        if hasattr(self, '_stock_name_cache') and stock_code in self._stock_name_cache:
            return self._stock_name_cache[stock_code]
        
        # 初始化缓存
        if not hasattr(self, '_stock_name_cache'):
            self._stock_name_cache = {}
        
        try:
            # 根据市场/类型选择基础信息接口
            if _is_hk_market(stock_code):
                ts_code = self._convert_hk_stock_code_for_tushare(stock_code)
                api_name = "hk_basic"
            elif _is_etf_code(stock_code):
                ts_code = self._convert_stock_code(stock_code)
                api_name = "fund_basic"
            else:
                ts_code = self._convert_stock_code(stock_code)
                api_name = "stock_basic"

            df = self._invoke_pro_api(
                api_name,
                ts_code=ts_code,
                fields='ts_code,name',
            )
            
            if df is not None and not df.empty:
                name = df.iloc[0]['name']
                self._stock_name_cache[stock_code] = name
                logger.debug(f"Tushare fetched stock name successfully: {stock_code} -> {name}")
                return name
        except TusharePermissionError:
            return None
        except Exception as e:
            logger.warning(f"Tushare failed to fetch stock name for {stock_code}: {e}")
        
        return None
    
    def get_stock_list(self) -> Optional[pd.DataFrame]:
        """
        获取股票列表
        
        使用 Tushare 的 stock_basic 接口获取 A 股列表（不含港股）。
        
        Returns:
            包含 code, name, industry, area, market 列的 DataFrame，失败返回 None
        """
        if self._api is None:
            logger.warning("Tushare API not initialized, cannot fetch stock list")
            return None
        
        try:
            df = self._invoke_pro_api(
                "stock_basic",
                exchange='',
                list_status='L',
                fields='ts_code,name,industry,area,market',
            )

            if df is None or df.empty:
                return None

            df = df.copy()
            df['code'] = df['ts_code'].astype(str).str.split('.').str[0]

            if not hasattr(self, '_stock_name_cache'):
                self._stock_name_cache = {}
            for _, row in df.iterrows():
                self._stock_name_cache[row['code']] = row['name']

            logger.info(f"Tushare fetched stock list successfully: {len(df)} records")
            return df[['code', 'name', 'industry', 'area', 'market']]
        except TusharePermissionError:
            return None
        except Exception as e:
            logger.warning(f"Tushare failed to fetch stock list: {e}")

        return None
    
    def get_realtime_quote(self, stock_code: str) -> Optional[UnifiedRealtimeQuote]:
        """
        获取实时行情

        策略：
        1. 优先尝试 Pro 接口（需要2000积分）：数据全，稳定性高
        2. 失败降级到旧版接口：门槛低，数据较少

        Args:
            stock_code: 股票代码

        Returns:
            UnifiedRealtimeQuote 对象，失败返回 None
        """
        if self._api is None:
            return None

        # HK stocks not supported by Tushare
        if _is_hk_market(stock_code):
            logger.debug(f"TushareFetcher skipping HK stock realtime quote for {stock_code}")
            return None

        normalized_code = normalize_stock_code(stock_code)

        from .realtime_types import (
            RealtimeSource,
            safe_float, safe_int
        )

        # 尝试 Pro 接口（若此前已确认无权限则直接跳过，不占用限流配额）
        try:
            ts_code = self._convert_stock_code(stock_code)
            df = self._invoke_pro_api("quotation", ts_code=ts_code)

            if df is not None and not df.empty:
                row = df.iloc[0]
                logger.debug(f"Tushare Pro realtime quote fetched successfully: {stock_code}")

                return UnifiedRealtimeQuote(
                    code=normalized_code,
                    name=str(row.get('name', '')),
                    source=RealtimeSource.TUSHARE,
                    price=safe_float(row.get('price')),
                    change_pct=safe_float(row.get('pct_chg')),  # Pro 接口通常直接返回涨跌幅
                    change_amount=safe_float(row.get('change')),
                    volume=safe_int(row.get('vol')),
                    amount=safe_float(row.get('amount')),
                    high=safe_float(row.get('high')),
                    low=safe_float(row.get('low')),
                    open_price=safe_float(row.get('open')),
                    pre_close=safe_float(row.get('pre_close')),
                    turnover_rate=safe_float(row.get('turnover_ratio')), # Pro 接口可能有换手率
                    pe_ratio=safe_float(row.get('pe')),
                    pb_ratio=safe_float(row.get('pb')),
                    total_mv=safe_float(row.get('total_mv')),
                )
        except Exception as e:
            # 仅记录调试日志，不报错，继续尝试降级
            logger.debug(f"Tushare Pro realtime quote unavailable (possibly insufficient points): {e}")

        # 降级：尝试旧版接口
        try:
            import tushare as ts

            symbol = self._get_legacy_realtime_symbol(stock_code)

            # 调用旧版实时接口 (ts.get_realtime_quotes)
            df = ts.get_realtime_quotes(symbol)

            if df is None or df.empty:
                return None

            row = df.iloc[0]

            # 计算涨跌幅（缺失价格或昨收时不伪造 0 涨跌幅，交由备用数据源补全）
            price = safe_float(row.get('price'))
            pre_close = safe_float(row.get('pre_close'))
            if price is None or price <= 0 or pre_close is None or pre_close <= 0:
                return None

            change_amount = price - pre_close
            change_pct = (change_amount / pre_close) * 100

            raw_volume = safe_int(row.get('volume'))
            volume = raw_volume // 100 if raw_volume is not None else None
            raw_name = row.get('name')
            name = "" if pd.isna(raw_name) else str(raw_name)

            # 构建统一对象
            return UnifiedRealtimeQuote(
                code=normalized_code,
                name=name,
                source=RealtimeSource.TUSHARE,
                price=price,
                change_pct=round(change_pct, 2),
                change_amount=round(change_amount, 2),
                volume=volume,  # 转换为手
                amount=safe_float(row.get('amount')),
                high=safe_float(row.get('high')),
                low=safe_float(row.get('low')),
                open_price=safe_float(row.get('open')),
                pre_close=pre_close,
            )

        except Exception as e:
            logger.warning(f"Tushare (legacy) failed to fetch realtime quote for {stock_code}: {e}")
            return None

    def get_main_indices(self, region: str = "cn") -> Optional[List[dict]]:
        """
        获取主要指数实时行情 (Tushare Pro)，仅支持 A 股
        """
        if region != "cn":
            return None
        if self._api is None or self.is_api_denied("index_daily"):
            return None

        from .realtime_types import safe_float

        # 指数映射：Tushare代码 -> 名称
        indices_map = {
            '000001.SH': '上证指数',
            '399001.SZ': '深证成指',
            '399006.SZ': '创业板指',
            '000688.SH': '科创50',
            '000016.SH': '上证50',
            '000300.SH': '沪深300',
        }

        try:
            # Tushare index_daily 获取历史数据，实时数据需用其他接口或估算
            # 由于 Tushare 免费用户可能无法获取指数实时行情，这里作为备选
            # 使用 index_daily 获取最近交易日数据（20 天窗口可覆盖春节/国庆长假）

            china_now = self._get_china_now()
            expected_date = self._resolve_expected_cn_index_date(china_now)
            end_date = china_now.strftime('%Y%m%d')
            start_date = (china_now - timedelta(days=20)).strftime('%Y%m%d')

            results = []

            # 批量获取所有指数数据
            for ts_code, name in indices_map.items():
                try:
                    df = self._invoke_pro_api(
                        "index_daily",
                        ts_code=ts_code,
                        start_date=start_date,
                        end_date=end_date,
                    )
                    if df is not None and not df.empty:
                        if 'trade_date' not in df.columns:
                            continue
                        row = df.sort_values('trade_date', ascending=False).iloc[0]
                        raw_trade_date = str(row.get('trade_date') or '').strip().replace('-', '')[:8]
                        try:
                            row_date = datetime.strptime(raw_trade_date, '%Y%m%d').date()
                        except ValueError:
                            continue
                        if expected_date is not None and row_date < expected_date:
                            continue

                        current = safe_float(row.get('close'))
                        change_pct = safe_float(row.get('pct_chg'))
                        if current is None or current <= 0 or change_pct is None:
                            continue
                        prev_close = safe_float(row.get('pre_close'), default=0.0)
                        change_val = safe_float(row.get('change'))
                        if change_val is None:
                            change_val = round(current - prev_close, 4) if prev_close > 0 else 0.0
                        amount_val = safe_float(row.get('amount'), default=0.0)

                        results.append({
                            'code': ts_code.split('.')[0], # 兼容 sh000001 格式需转换，这里保持纯数字
                            'name': name,
                            'current': current,
                            'change': change_val,
                            'change_pct': change_pct,
                            'open': safe_float(row.get('open'), default=0.0),
                            'high': safe_float(row.get('high'), default=0.0),
                            'low': safe_float(row.get('low'), default=0.0),
                            'prev_close': prev_close,
                            'volume': safe_float(row.get('vol'), default=0.0),
                            'amount': amount_val * 1000, # 千元转元
                            'amplitude': 0.0 # Tushare index_daily 不直接返回振幅
                        })
                except TusharePermissionError:
                    return None
                except Exception as e:
                    logger.debug(f"Tushare failed to fetch index {name}: {e}")
                    continue

            if results:
                return results
            else:
                logger.warning("[Tushare] No index quote data fetched")

        except Exception as e:
            logger.error(f"[Tushare] Failed to fetch index quotes: {e}")

        return None

    def get_market_stats(self, *, allow_cache: bool = True) -> Optional[dict]:
        """
        获取市场涨跌统计 (Tushare Pro)
        2000积分 每天访问该接口 ts.pro_api().rt_k 两次
        接口限制见：https://tushare.pro/document/1?doc_id=108

        实时行情与日线均发起新请求，交易日历可从缓存读取。
        """
        if self._api is None:
            return None

        try:
            logger.info("[Tushare] Fetching market stats via ts.pro_api()...")
            
            # 获取当前中国时间，判断是否在交易时间内
            china_now = self._get_china_now()
            current_clock = china_now.strftime("%H:%M")
            current_date = china_now.strftime("%Y%m%d")

            trade_dates = self._get_trade_dates(current_date)
            if not trade_dates:
                return None

            if current_date in trade_dates:
                if current_clock < '09:30' or current_clock > '16:30':
                    use_realtime = False
                else:
                    use_realtime = True
            else:
                use_realtime = False

            # 若实盘的时候使用 则使用其他可以实盘获取的数据源 akshare、efinance
            if use_realtime:
                if self.is_api_denied("rt_k"):
                    return None
                try:
                    df = self._call_api_with_rate_limit("rt_k", ts_code='3*.SZ,6*.SH,0*.SZ,92*.BJ')
                    if df is not None and not df.empty:
                        return self._calc_market_stats(df)
                except TusharePermissionError:
                    return None
                except Exception as e:
                    logger.error(f"[Tushare] ts.pro_api().rt_k failed to fetch realtime data: {e}")
                    return None
            else:

                if current_date not in trade_dates:
                    last_date = self._pick_trade_date(trade_dates, use_today=True)  # 拿最近的日期
                else:
                    if current_clock < '09:30': 
                        last_date = self._pick_trade_date(trade_dates, use_today=False)  # 拿取前一天的数据
                    else:  # 即 '> 16:30'                  
                        last_date = self._pick_trade_date(trade_dates, use_today=True)  # 拿取当天的数据

                if last_date is None or self.is_api_denied("daily") or self.is_api_denied("stock_basic"):
                    return None

                try:
                    df = self._call_api_with_rate_limit(
                        "daily",
                        ts_code='3*.SZ,6*.SH,0*.SZ,92*.BJ',
                        start_date=last_date,
                        end_date=last_date,
                    )
                    if df is None or df.empty:
                        return None
                    # 为防止不同接口返回的列名大小写不一致（例如 rt_k 返回小写，daily 返回大写），统一将列名转为小写
                    df = df.copy()
                    df.columns = [col.lower() for col in df.columns]

                    # 获取股票基础信息（包含代码和名称）
                    df_basic = self._call_api_with_rate_limit("stock_basic", fields='ts_code,name')
                    if df_basic is not None and not df_basic.empty:
                        df_basic = df_basic.copy()
                        df_basic.columns = [col.lower() for col in df_basic.columns]
                        if 'ts_code' in df_basic.columns and 'ts_code' in df.columns:
                            df = pd.merge(df, df_basic, on='ts_code', how='left')
                    # 将 daily 的 amount 列的值乘以 1000 来和其他数据源保持一致；
                    # 保留无法解析的非空原始值，避免将损坏数据静默转为 NaN 伪装成停牌空值
                    if 'amount' in df.columns:
                        numeric_amounts = pd.to_numeric(df['amount'], errors='coerce')
                        df['amount'] = [
                            val * 1000 if pd.notna(val) else raw
                            for val, raw in zip(numeric_amounts, df['amount'])
                        ]

                    return self._calc_market_stats(df)
                except TusharePermissionError:
                    return None
                except Exception as e:
                    logger.error(f"[Tushare] ts.pro_api().daily failed to fetch data: {e}")
                    

            
        except Exception as e:
            logger.error(f"[Tushare] Failed to fetch market stats: {e}")

        return None
    
    def _calc_market_stats(
            self,
            df: pd.DataFrame,
            ) -> Optional[Dict[str, Any]]:
            """从行情 DataFrame 计算涨跌统计。"""
            import math
            import numpy as np
            from .realtime_types import safe_float

            df = df.copy()
            
            # 1. 提取基础比对数据：最新价、昨收
            # 兼容不同接口返回的列名 sina/em efinance tushare xtdata
            code_col = next((c for c in ['代码', '股票代码', 'ts_code','stock_code'] if c in df.columns), None)
            name_col = next((c for c in ['名称', '股票名称','name','name'] if c in df.columns), None)
            close_col = next((c for c in ['最新价', '最新价', 'close','lastPrice'] if c in df.columns), None)
            pre_close_col = next((c for c in ['昨收', '昨日收盘', 'pre_close','lastClose'] if c in df.columns), None)
            amount_col = next((c for c in ['成交额', '成交额', 'amount','amount'] if c in df.columns), None) 
            
            if (
                code_col is None
                or name_col is None
                or close_col is None
                or pre_close_col is None
                or amount_col is None
            ):
                return None

            codes = df[code_col]
            names = df[name_col]
            amounts = df[amount_col]

            limit_up_count = 0
            limit_down_count = 0
            up_count = 0
            down_count = 0
            flat_count = 0
            valid_rows = 0
            total_amount = 0.0

            for code, name, raw_close, raw_pre_close, raw_amount in zip(
                codes, names, df[close_col], df[pre_close_col], amounts
            ):
                current_price = safe_float(raw_close)
                pre_close = safe_float(raw_pre_close)
                amount_val = safe_float(raw_amount)

                if amount_val is not None and (not math.isfinite(amount_val) or amount_val < 0):
                    return None

                # Genuine suspended stocks have 0 turnover or standard blank/'-' quotes without turnover.
                if amount_val == 0:
                    continue

                is_blank_close = pd.isna(raw_close) or str(raw_close).strip() in {"", "-"}
                is_blank_pre_close = pd.isna(raw_pre_close) or str(raw_pre_close).strip() in {"", "-"}
                is_blank_amount = pd.isna(raw_amount) or str(raw_amount).strip() in {"", "-"}
                if amount_val is None and is_blank_amount and (is_blank_close or is_blank_pre_close):
                    continue

                # Active/traded or corrupted rows must have valid finite prices, finite positive
                # turnover, and stock_basic identity; fail closed (return None) so
                # DataFetcherManager falls back to complete market stats.
                if (
                    current_price is None
                    or not math.isfinite(current_price)
                    or current_price <= 0
                    or pre_close is None
                    or not math.isfinite(pre_close)
                    or pre_close <= 0
                    or amount_val is None
                ):
                    return None

                code_str = "" if pd.isna(code) else str(code).strip()
                name_str = "" if pd.isna(name) else str(name).strip()
                if not code_str or not name_str:
                    return None

                # 获取去除前缀的纯数字代码
                pure_code = normalize_stock_code(code_str)

                # A. 确定每只股票的涨跌幅比例 (使用纯数字代码判断)
                if is_bse_code(pure_code): 
                    ratio = 0.30
                elif is_kc_cy_stock(pure_code): #pure_code.startswith(('688', '30')):
                    ratio = 0.20
                elif is_st_stock(name_str): #'ST' in str_name:
                    ratio = 0.05
                else:
                    ratio = 0.10

                # B. 严格按照 A 股规则计算涨跌停价：昨收 * (1 ± 比例) -> 四舍五入保留2位小数
                limit_up_price = np.floor(pre_close * (1 + ratio) * 100 + 0.5) / 100.0
                limit_down_price = np.floor(pre_close * (1 - ratio) * 100 + 0.5) / 100.0

                limit_up_price_Tolerance = round(abs(pre_close * (1 + ratio) - limit_up_price), 10)
                limit_down_price_Tolerance = round(abs(pre_close * (1 - ratio) - limit_down_price), 10)

                # C. 精确比对
                valid_rows += 1
                total_amount += amount_val
                is_limit_up = abs(current_price - limit_up_price) <= limit_up_price_Tolerance
                is_limit_down = abs(current_price - limit_down_price) <= limit_down_price_Tolerance

                if is_limit_up:
                    limit_up_count += 1
                if is_limit_down:
                    limit_down_count += 1

                if current_price > pre_close:
                    up_count += 1
                elif current_price < pre_close:
                    down_count += 1
                else:
                    flat_count += 1
                    
            if valid_rows == 0 or not math.isfinite(total_amount):
                return None

            # 统计数量
            return {
                'up_count': up_count,
                'down_count': down_count,
                'flat_count': flat_count,
                'limit_up_count': limit_up_count,
                'limit_down_count': limit_down_count,
                'total_amount': float(total_amount) / 1e8,
            }

    def get_trade_time(self,early_time='09:30',late_time='16:30') -> Optional[str]:
        '''
        获取当前时间可以获得数据的开始时间日期

        Args:
                early_time: 默认 '09:30'
                late_time: 默认 '16:30'
                early_time-late_time 之间为使用上一个交易日数据的时间段，其他时间为使用当天数据的时间段
        Returns:
                start_date: 可以获得数据的开始日期
        '''
        china_now = self._get_china_now()
        china_date = china_now.strftime("%Y%m%d")
        china_clock = china_now.strftime("%H:%M")

        trade_dates = self._get_trade_dates(china_date)
        if not trade_dates:
            return None

        if china_date in trade_dates:
            if  early_time < china_clock < late_time: # 使用上一个交易日数据的时间段
                use_today = False
            else:
                use_today = True
        else:
            # 非交易日： today不在trade_dates中，trade_dates[0]就是最近交易日
            use_today = True

        start_date = self._pick_trade_date(trade_dates, use_today=use_today)
        if start_date is None:
            return None

        if not use_today:
            logger.info(
                f"[Tushare] Current time {china_clock} may not have today's chip distribution yet; "
                f"trying previous trade date {start_date}"
            )

        return start_date

    def is_trading_day(self) -> bool:
        """检查今天是否为 A 股交易日。"""
        china_now = self._get_china_now()
        china_date = china_now.strftime("%Y%m%d")
        trade_dates = self._get_trade_dates(china_date)
        return china_date in trade_dates if trade_dates else china_now.weekday() < 5

    def get_sector_rankings(self, n: int = 5) -> Optional[Tuple[list, list]]:
        """
        获取行业板块涨跌榜 (Tushare Pro)
        
        数据源优先级：
        1. 同花顺接口 (ts.pro_api().moneyflow_ind_ths)
        2. 东财接口 (ts.pro_api().moneyflow_ind_dc)
        注意：每个接口的行业分类和板块定义不同，会导致结果两者不一致
        """
        def _get_rank_top_n(df: pd.DataFrame, change_col: str, industry_name: str, n: int) -> Optional[Tuple[list, list]]:
            if change_col not in df.columns or industry_name not in df.columns:
                return None
            df = df.copy()
            df[change_col] = pd.to_numeric(df[change_col], errors='coerce')
            df = df.dropna(subset=[change_col])
            if df.empty:
                return None

            # 涨幅前n
            top = df.nlargest(n, change_col)
            top_sectors = [
                {'name': row[industry_name], 'change_pct': row[change_col]}
                for _, row in top.iterrows()
            ]

            bottom = df.nsmallest(n, change_col)
            bottom_sectors = [
                {'name': row[industry_name], 'change_pct': row[change_col]}
                for _, row in bottom.iterrows()
            ]
            return top_sectors, bottom_sectors

        if self._api is None or (
            self.is_api_denied("moneyflow_ind_ths") and self.is_api_denied("moneyflow_ind_dc")
        ):
            return None

        # 15:30之后才有当天数据
        start_date = self.get_trade_time(early_time='00:00', late_time='15:30')
        if not start_date:
            return None

        # 优先同花顺接口
        if not self.is_api_denied("moneyflow_ind_ths"):
            logger.info("[Tushare] Fetching sector rankings via ts.pro_api().moneyflow_ind_ths (THS)...")
            try:
                df = self._call_api_with_rate_limit("moneyflow_ind_ths", trade_date=start_date)
                if df is not None and not df.empty:
                    change_col = 'pct_change'
                    name = 'industry'
                    ranked = _get_rank_top_n(df, change_col, name, n)
                    if ranked is not None:
                        return ranked
            except TusharePermissionError:
                pass
            except Exception as e:
                logger.warning(
                    f"[Tushare] Failed to fetch THS industry sector rankings: {e}; "
                    "trying EastMoney endpoint"
                )

        # 同花顺接口失败，降级尝试东财接口
        if not self.is_api_denied("moneyflow_ind_dc"):
            logger.info("[Tushare] Fetching sector rankings via ts.pro_api().moneyflow_ind_dc (EastMoney)...")
            try:
                df = self._call_api_with_rate_limit("moneyflow_ind_dc", trade_date=start_date)
                if df is not None and not df.empty:
                    if 'content_type' not in df.columns:
                        return None
                    df = df[df['content_type'] == '行业']  # 过滤出行业板块
                    change_col = 'pct_change'
                    name = 'name'
                    ranked = _get_rank_top_n(df, change_col, name, n)
                    if ranked is not None:
                        return ranked
            except TusharePermissionError:
                return None
            except Exception as e:
                logger.warning(f"[Tushare] Failed to fetch EastMoney industry sector rankings: {e}")
                return None
        
        # 获取为空或者接口调用失败，返回 None
        return None
    
    

    
    def get_chip_distribution(self, stock_code: str) -> Optional[ChipDistribution]:
        """
        获取筹码分布数据
        
        数据来源：ts.pro_api().cyq_chips()
        包含：获利比例、平均成本、筹码集中度
        
        注意：ETF/指数没有筹码分布数据，会直接返回 None；港股不支持，直接返回 None。
        5000积分以下每天访问15次,每小时访问5次
        
        Args:
            stock_code: 股票代码
            
        Returns:
            ChipDistribution 对象（最新交易日的数据），获取失败返回 None

        """
        if _is_us_code(stock_code):
            logger.warning(f"[Tushare] TushareFetcher does not support chip distribution for US stock {stock_code}")
            return chip_unavailable('Unsupported')
        
        if _is_etf_code(stock_code):
            logger.warning(f"[Tushare] TushareFetcher does not support chip distribution for ETF {stock_code}")
            return chip_unavailable('Unsupported')

        if _is_hk_market(stock_code):
            logger.warning(f"[Tushare] TushareFetcher does not support chip distribution for HK stock {stock_code}")
            return chip_unavailable('Unsupported')
        
        if self._api is None:
            return chip_unavailable("NotConfigured")
        if self.is_api_denied("cyq_chips"):
            return chip_unavailable("PermissionCooldown")

        try:
            # 19点之后才有当天数据
            start_date = self.get_trade_time(early_time='00:00', late_time='19:00') 
            if not start_date:
                return None

            ts_code = self._convert_stock_code(stock_code)

            df = self._call_api_with_rate_limit(
                "cyq_chips",
                ts_code=ts_code,
                start_date=start_date,
                end_date=start_date,
            )
            if df is not None and not df.empty:
                from .realtime_types import safe_float

                daily_df = self._call_api_with_rate_limit(
                    "daily",
                    ts_code=ts_code,
                    start_date=start_date,
                    end_date=start_date,
                )
                if daily_df is None or daily_df.empty:
                    return None
                current_price = safe_float(daily_df.iloc[0].get('close'))
                if current_price is None or current_price <= 0:
                    return None
                metrics = self.compute_cyq_metrics(df, current_price)

                chip = ChipDistribution(
                    code=stock_code,
                    source="tushare",
                    date=datetime.strptime(start_date, '%Y-%m-%d' if '-' in start_date else '%Y%m%d').strftime('%Y-%m-%d'),
                    profit_ratio=metrics['获利比例'],
                    avg_cost=metrics['平均成本'],
                    cost_90_low=metrics['90成本-低'],
                    cost_90_high=metrics['90成本-高'],
                    concentration_90=metrics['90集中度'],
                    cost_70_low=metrics['70成本-低'],
                    cost_70_high=metrics['70成本-高'],
                    concentration_70=metrics['70集中度'],
                )
                
                logger.info(
                    f"[ChipDistribution] {stock_code} date={chip.date}: profit_ratio={chip.profit_ratio:.1%}, "
                    f"avg_cost={chip.avg_cost}, concentration_90={chip.concentration_90:.2%}, "
                    f"concentration_70={chip.concentration_70:.2%}"
                )
                return chip
        except TusharePermissionError:
            return chip_unavailable("PermissionDenied")
        except Exception as e:
            reason = chip_error_code(e)
            logger.warning("Tushare chip distribution failed for %s (%s)", stock_code, reason)
            return chip_unavailable(reason)

    def compute_cyq_metrics(self, df: pd.DataFrame, current_price: float) -> dict:
        """
        基于 Tushare 的筹码分布明细表 (cyq_chips) 计算常用筹码指标  
        :param df: 包含 'price' 和 'percent' 列的 DataFrame  
        :param current_price: 股票当天的当前价/收盘价 (用于计算获利比例)  
        :return: 包含各项筹码指标的字典  
        """
        import numpy as np

        if df is None or df.empty or 'price' not in df.columns or 'percent' not in df.columns:
            raise ValueError("Invalid cyq_chips data: missing required price/percent columns")

        df_clean = df.copy()
        df_clean['price'] = pd.to_numeric(df_clean['price'], errors='coerce')
        df_clean['percent'] = pd.to_numeric(df_clean['percent'], errors='coerce')
        if (
            df_clean['price'].isna().any()
            or df_clean['percent'].isna().any()
            or (~np.isfinite(df_clean['price'])).any()
            or (~np.isfinite(df_clean['percent'])).any()
            or (df_clean['price'] <= 0).any()
            or (df_clean['percent'] < 0).any()
        ):
            raise ValueError("Invalid cyq_chips data: contains invalid price or percent rows")

        # 1. 确保按价格从小到大排序 (Tushare 返回的数据往往是纯倒序的)
        df_sorted = df_clean.sort_values(by='price', ascending=True).reset_index(drop=True)

        # 2. 防止原始数据 percent 总和产生浮点数误差，归一化到 100%
        total_percent = float(df_sorted['percent'].sum())
        if df_sorted.empty or not np.isfinite(total_percent) or total_percent <= 0:
            raise ValueError("Invalid cyq_chips data: empty or non-positive total percent")

        df_sorted['norm_percent'] = df_sorted['percent'] / total_percent * 100

        # 3. 计算筹码的累积分布
        df_sorted['cumsum'] = df_sorted['norm_percent'].cumsum()

        # --- 获利比例 ---
        # 所有价格 <= 当前价的筹码之和
        winner_rate = df_sorted[df_sorted['price'] <= current_price]['norm_percent'].sum()

        # --- 平均成本 ---
        # 价格的加权平均值
        avg_cost = np.average(df_sorted['price'], weights=df_sorted['norm_percent'])

        # --- 辅助函数：求指定累积比例处的价格 ---
        def get_percentile_price(target_pct):
            # 寻找累积求和第一次大于等于目标百分比的行索引
            idx = df_sorted['cumsum'].searchsorted(target_pct)
            idx = min(idx, len(df_sorted) - 1) # 防止越界
            return df_sorted.loc[idx, 'price']

        # --- 90% 成本区与集中度 ---
        # 去头去尾各 5%
        cost_90_low = get_percentile_price(5)
        cost_90_high = get_percentile_price(95)
        if (cost_90_high + cost_90_low) != 0:
            concentration_90 = (cost_90_high - cost_90_low) / (cost_90_high + cost_90_low) * 100
        else:
            concentration_90 = 0.0
            
        # --- 70% 成本区与集中度 ---
        # 去头去尾各 15%
        cost_70_low = get_percentile_price(15)
        cost_70_high = get_percentile_price(85)
        if (cost_70_high + cost_70_low) != 0:
            concentration_70 = (cost_70_high - cost_70_low) / (cost_70_high + cost_70_low) * 100
        else:
            concentration_70 = 0.0

        # 返回格式化结果
        return {
            "获利比例": round(winner_rate/100, 4), # /100 与akshare保持一致，返回小数格式
            "平均成本": round(avg_cost, 4),
            "90成本-低": round(cost_90_low, 4),
            "90成本-高": round(cost_90_high, 4),
            "90集中度": round(concentration_90/100, 4),
            "70成本-低": round(cost_70_low, 4),
            "70成本-高": round(cost_70_high, 4),
            "70集中度": round(concentration_70/100, 4)
        }

    def get_minute_bars(
        self,
        stock_code: str,
        freq: str = "5min",
        days: int = 1,
    ) -> Optional[pd.DataFrame]:
        """
        获取个股分钟K线数据 (stk_mins, doc_id=370)

        Args:
            stock_code: 股票代码，如 "600519.SH"
            freq: 分钟频率，支持 1min/5min/15min/30min/60min
            days: 取最近几个交易日的数据，默认 1

        Returns:
            包含 ts_code/datetime/open/high/low/close/volume 的 DataFrame，失败返回 None
        """
        if self._api is None:
            return None
        if _is_us_code(stock_code) or _is_hk_market(stock_code):
            return None
        if _is_etf_code(stock_code):
            return None

        try:
            ts_code = self._convert_stock_code(stock_code)
            trade_dates = self._get_trade_dates()
            if not trade_dates:
                return None

            target_dates = trade_dates[:min(days, len(trade_dates))]
            start_date = target_dates[-1]
            end_date = target_dates[0]

            df = self._call_api_with_rate_limit(
                "stk_mins",
                ts_code=ts_code,
                freq=freq,
                start_date=start_date,
                end_date=end_date,
            )

            if df is None or df.empty:
                return None

            required_cols = ["datetime", "open", "high", "low", "close", "volume"]
            for col in required_cols:
                if col not in df.columns:
                    logger.warning(f"[Tushare] stk_mins 缺少必要列 {col}")
                    return None

            return df[required_cols].copy()

        except Exception as e:
            logger.warning(f"[Tushare] 获取分钟K线失败 {stock_code}: {e}")
            return None

    def compute_chip_from_minutes(
        self, bars: pd.DataFrame, current_price: float
    ) -> Optional[dict]:
        """
        基于分钟K线聚合数据估算筹码分布指标

        算法：按价格分仓，每根 bar 的 volume 按 [low, high] 区间占比加权分配到各价格 bin，
        再复用 compute_cyq_metrics 的 percentile 查找逻辑输出指标。

        Args:
            bars: get_minute_bars() 返回的 DataFrame，需含 low/high/close/volume 列
            current_price: 当前/收盘价（用于计算获利比例）

        Returns:
            同 compute_cyq_metrics 返回的指标字典，失败返回 None
        """
        import numpy as np

        if bars is None or bars.empty:
            return None

        try:
            bars = bars.copy()
            bars["range"] = bars["high"] - bars["low"]
            # 过滤无效 bar（range==0 会导致除零）
            bars = bars[bars["range"] > 0].reset_index(drop=True)
            if bars.empty:
                return None

            price_min = bars["low"].min()
            price_max = bars["high"].max()
            num_bins = 200

            bin_edges = np.linspace(price_min, price_max, num_bins + 1)
            bin_centers = (bin_edges[:-1] + bin_edges[1:]) / 2
            chip_weights = np.zeros(num_bins)

            for _, row in bars.iterrows():
                low, high, vol = row["low"], row["high"], row["volume"]
                bar_range = high - low
                # volume 按价格区间比例分配到各 bin
                for i in range(num_bins):
                    bin_low = bin_edges[i]
                    bin_high = bin_edges[i + 1]
                    # 该 bin 在 [low, high] 范围内的长度
                    overlap = max(0.0, min(high, bin_high) - max(low, bin_low))
                    weight = vol * (overlap / bar_range)
                    chip_weights[i] += weight

            total = chip_weights.sum()
            if total <= 0:
                return None

            norm_weights = chip_weights / total * 100
            cumsum = np.cumsum(norm_weights)

            # 复用 compute_cyq_metrics percentile 查找逻辑
            def get_percentile_price(target_pct):
                idx = np.searchsorted(cumsum, target_pct)
                idx = min(idx, num_bins - 1)
                return bin_centers[idx]

            winner_rate = np.sum(norm_weights[bin_centers <= current_price])

            avg_cost = np.average(bin_centers, weights=norm_weights)

            cost_90_low = get_percentile_price(5)
            cost_90_high = get_percentile_price(95)
            concentration_90 = (
                (cost_90_high - cost_90_low) / (cost_90_high + cost_90_low) * 100
                if (cost_90_high + cost_90_low) != 0
                else 0.0
            )

            cost_70_low = get_percentile_price(15)
            cost_70_high = get_percentile_price(85)
            concentration_70 = (
                (cost_70_high - cost_70_low) / (cost_70_high + cost_70_low) * 100
                if (cost_70_high + cost_70_low) != 0
                else 0.0
            )

            return {
                "获利比例": round(winner_rate / 100, 4),
                "平均成本": round(avg_cost, 4),
                "90成本-低": round(cost_90_low, 4),
                "90成本-高": round(cost_90_high, 4),
                "90集中度": round(concentration_90 / 100, 4),
                "70成本-低": round(cost_70_low, 4),
                "70成本-高": round(cost_70_high, 4),
                "70集中度": round(concentration_70 / 100, 4),
            }

        except Exception as e:
            logger.warning(f"[Tushare] compute_chip_from_minutes 计算失败: {e}")
            return None

    def get_chip_from_minutes(
        self, stock_code: str, freq: str = "5min", days: int = 1
    ) -> Optional[ChipDistribution]:
        """
        基于分钟K线聚合估算筹码分布（高频近似版本）

        当 Tushare stk_mins 权限未开通时返回 None。
        估算结果不等同于真实持仓成本，仅作为盘口活跃度的参考。

        Args:
            stock_code: 股票代码
            freq: 分钟频率，默认 5min
            days: 取最近几个交易日，默认 1

        Returns:
            ChipDistribution(source="tushare_minute")，失败返回 None
        """
        bars = self.get_minute_bars(stock_code, freq=freq, days=days)
        if bars is None or bars.empty:
            return None

        # 当前价取最后一根 bar 的 close
        current_price = float(bars.iloc[-1]["close"])

        metrics = self.compute_chip_from_minutes(bars, current_price)
        if metrics is None:
            return None

        trade_dates = self._get_trade_dates()
        date_str = trade_dates[0] if trade_dates else ""
        formatted_date = (
            datetime.strptime(date_str, "%Y%m%d").strftime("%Y-%m-%d")
            if date_str
            else ""
        )

        chip = ChipDistribution(
            code=stock_code,
            date=formatted_date,
            source="tushare_minute",
            profit_ratio=metrics["获利比例"],
            avg_cost=metrics["平均成本"],
            cost_90_low=metrics["90成本-低"],
            cost_90_high=metrics["90成本-高"],
            concentration_90=metrics["90集中度"],
            cost_70_low=metrics["70成本-低"],
            cost_70_high=metrics["70成本-高"],
            concentration_70=metrics["70集中度"],
        )

        logger.info(
            f"[分钟筹码] {stock_code} freq={freq}: 获利比例={chip.profit_ratio:.1%}, "
            f"平均成本={chip.avg_cost}, 90%集中度={chip.concentration_90:.2%}"
        )
        return chip

    # ============================================================
    # Tushare 数据增强：资金流向 / 融资融券 / 筹码胜率 / 技术面因子
    # ============================================================

    def get_money_flow(self, stock_code: str, trade_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """
        获取个股资金流向数据 (Tushare moneyflow, doc_id=170)
        """
        if self._api is None:
            return None
        if _is_us_code(stock_code) or _is_hk_market(stock_code):
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time='00:00', late_time='18:00')
            if not trade_date:
                return None

            ts_code = self._convert_stock_code(stock_code)
            fields = ("ts_code,trade_date,buy_elg_amount,sell_elg_amount,"
                      "buy_lg_amount,sell_lg_amount,buy_md_amount,sell_md_amount,"
                      "buy_sm_amount,sell_sm_amount,net_mf_amount")
            df = self._call_api_with_rate_limit(
                "moneyflow", ts_code=ts_code, trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                row = df.iloc[0].to_dict()
                net_mf = safe_float(row.get('net_mf_amount', 0), 0)
                buy_elg = safe_float(row.get('buy_elg_amount', 0), 0)
                sell_elg = safe_float(row.get('sell_elg_amount', 0), 0)
                buy_lg = safe_float(row.get('buy_lg_amount', 0), 0)
                sell_lg = safe_float(row.get('sell_lg_amount', 0), 0)

                major_net = (buy_elg - sell_elg) + (buy_lg - sell_lg)
                retail_net = safe_float(row.get('buy_sm_amount', 0), 0) - safe_float(row.get('sell_sm_amount', 0), 0)

                result = {
                    'ts_code': ts_code,
                    'trade_date': row.get('trade_date', trade_date),
                    'net_mf_amount': net_mf,
                    'major_net_amount': major_net,
                    'retail_net_amount': retail_net,
                    'buy_elg_amount': buy_elg,
                    'sell_elg_amount': sell_elg,
                    'buy_lg_amount': buy_lg,
                    'sell_lg_amount': sell_lg,
                }
                logger.info(f"[资金流向] {stock_code} 主力净流入={major_net/1e4:.0f}万, "
                           f"散户净流入={retail_net/1e4:.0f}万")
                return result

        except Exception as e:
            logger.warning(f"[Tushare] 获取资金流向失败 {stock_code}: {e}")
            return None

    def get_margin_detail(self, stock_code: str, trade_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """
        获取融资融券明细数据 (Tushare margin_detail, doc_id=59)

        注意：该接口为 T+1 数据，交易所次日 ~9:00 发布。
        """
        if self._api is None:
            return None
        if _is_us_code(stock_code) or _is_hk_market(stock_code):
            return None

        try:
            if trade_date is None:
                # T+1 数据，始终取前一交易日
                trade_dates = self._get_trade_dates()
                trade_date = self._pick_trade_date(trade_dates, use_today=False) if trade_dates else None
            if not trade_date:
                return None

            ts_code = self._convert_stock_code(stock_code)
            fields = "ts_code,trade_date,rzye,rzmre,rzyeb,rqye,rqmcl,rqchl,rqyl"
            df = self._call_api_with_rate_limit(
                "margin_detail", ts_code=ts_code, trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                row = df.iloc[0].to_dict()
                result = {
                    'ts_code': ts_code,
                    'trade_date': row.get('trade_date', trade_date),
                    'rzye': safe_float(row.get('rzye'), 0),
                    'rzmre': safe_float(row.get('rzmre'), 0),
                    'rzyeb': safe_float(row.get('rzyeb'), 0),
                    'rqye': safe_float(row.get('rqye'), 0),
                    'rqyl': safe_float(row.get('rqyl'), 0),
                    'rqmcl': safe_float(row.get('rqmcl'), 0),
                    'rqchl': safe_float(row.get('rqchl'), 0),
                }
                logger.info(f"[融资融券] {stock_code} 融资余额={result['rzye']/1e8:.2f}亿")
                return result

        except Exception as e:
            logger.warning(f"[Tushare] 获取融资融券失败 {stock_code}: {e}")
            return None

    def get_cyq_winner(self, stock_code: str, trade_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """
        获取每日筹码及胜率数据 (Tushare cyq_perf, doc_id=293)

        注意：Tushare 实际接口名为 cyq_perf，非 cyq_winner。
        需要 10000 积分。
        """
        if self._api is None:
            return None
        if _is_us_code(stock_code) or _is_hk_market(stock_code):
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time='00:00', late_time='19:00')
            if not trade_date:
                return None

            ts_code = self._convert_stock_code(stock_code)
            df = self._call_api_with_rate_limit(
                "cyq_perf", ts_code=ts_code, trade_date=trade_date,
            )
            if df is not None and not df.empty:
                row = df.iloc[0].to_dict()
                cost_5 = safe_float(row.get('cost_5pct'), 0)
                cost_15 = safe_float(row.get('cost_15pct'), 0)
                cost_85 = safe_float(row.get('cost_85pct'), 0)
                cost_95 = safe_float(row.get('cost_95pct'), 0)
                weight_avg = safe_float(row.get('weight_avg'), 0)
                result = {
                    'ts_code': ts_code,
                    'trade_date': row.get('trade_date', trade_date),
                    'winner_rate': safe_float(row.get('winner_rate'), 0),
                    'cost_avg': weight_avg,  # cyq_perf 用 weight_avg 而非 cost_avg
                    'cost_5pct': cost_5,
                    'cost_95pct': cost_95,
                    'cost_15pct': cost_15,
                    'cost_85pct': cost_85,
                    'cost_50pct': safe_float(row.get('cost_50pct'), 0),
                    'his_low': safe_float(row.get('his_low'), 0),
                    'his_high': safe_float(row.get('his_high'), 0),
                    'concentration': round(((cost_95 + cost_85) / 2 - (cost_5 + cost_15) / 2) / weight_avg, 4) if weight_avg > 0 else 0,
                }
                logger.info(f"[筹码胜率] {stock_code} 胜率={result['winner_rate']:.1f}%, "
                           f"加权均价={weight_avg:.2f}")
                return result

        except Exception as e:
            logger.warning(f"[Tushare] 获取筹码胜率失败 {stock_code}: {e}")
            return None

    def get_technical_factors(self, stock_code: str, trade_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """
        获取技术面因子数据 (Tushare stk_factor_pro, doc_id=328)

        返回 MACD/RSI/KDJ/BOLL/CCI/ATR/MA 全套预计算指标（前复权口径）。
        """
        if self._api is None:
            return None
        if _is_us_code(stock_code) or _is_hk_market(stock_code):
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time='00:00', late_time='18:00')
            if not trade_date:
                return None

            ts_code = self._convert_stock_code(stock_code)
            df = self._call_api_with_rate_limit(
                "stk_factor_pro", ts_code=ts_code, trade_date=trade_date,
            )
            if df is not None and not df.empty:
                row = df.iloc[0].to_dict()
                result = {
                    'ts_code': ts_code,
                    'trade_date': row.get('trade_date', trade_date),
                    'close_qfq': safe_float(row.get('close_qfq')),
                    'macd_dif': safe_float(row.get('macd_dif_qfq')),
                    'macd_dea': safe_float(row.get('macd_dea_qfq')),
                    'macd': safe_float(row.get('macd_qfq')),
                    'rsi_6': safe_float(row.get('rsi_qfq_6')),
                    'rsi_12': safe_float(row.get('rsi_qfq_12')),
                    'rsi_24': safe_float(row.get('rsi_qfq_24')),
                    'kdj_k': safe_float(row.get('kdj_k_qfq')),
                    'kdj_d': safe_float(row.get('kdj_d_qfq')),
                    'kdj_j': safe_float(row.get('kdj_j_qfq')),
                    'boll_upper': safe_float(row.get('boll_upper_qfq')),
                    'boll_mid': safe_float(row.get('boll_mid_qfq')),
                    'boll_lower': safe_float(row.get('boll_lower_qfq')),
                    'cci': safe_float(row.get('cci_qfq')),
                    'atr': safe_float(row.get('atr_qfq')),
                    'ma5': safe_float(row.get('ma_qfq_5')),
                    'ma10': safe_float(row.get('ma_qfq_10')),
                    'ma20': safe_float(row.get('ma_qfq_20')),
                    'ma60': safe_float(row.get('ma_qfq_60')),
                    'vol': safe_float(row.get('vol')),
                }
                logger.info(f"[技术面因子] {stock_code} RSI12={result['rsi_12']}, "
                           f"KDJ_K={result['kdj_k']}, BOLL_MID={result['boll_mid']}")
                return result

        except Exception as e:
            logger.warning(f"[Tushare] 获取技术面因子失败 {stock_code}: {e}")
            return None

    def get_nineturn(self, stock_code: str, trade_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """获取神奇九转数据 (Tushare stk_nineturn, doc_id=364)。

        返回 TD Sequential 9 指标的上/下结构计数与9转信号。
        """
        if self._api is None:
            return None
        if _is_us_code(stock_code) or _is_hk_market(stock_code):
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time='00:00', late_time='18:00')
            if not trade_date:
                return None

            ts_code = self._convert_stock_code(stock_code)
            df = self._call_api_with_rate_limit(
                "stk_nineturn", ts_code=ts_code, trade_date=trade_date,
            )
            if df is not None and not df.empty:
                row = df.iloc[0].to_dict()
                up_count = safe_int(row.get('up_count'), 0)
                down_count = safe_int(row.get('down_count'), 0)
                nine_up = safe_int(row.get('nine_up_turn'), 0)
                nine_down = safe_int(row.get('nine_down_turn'), 0)
                result = {
                    'ts_code': ts_code,
                    'trade_date': row.get('trade_date', trade_date),
                    'up_count': up_count,
                    'down_count': down_count,
                    'nine_up_turn': nine_up,
                    'nine_down_turn': nine_down,
                }
                logger.info(f"[神奇九转] {stock_code} up={up_count} down={down_count} "
                           f"nine_up={nine_up} nine_down={nine_down}")
                return result

        except Exception as e:
            logger.warning(f"[Tushare] 获取神奇九转失败 {stock_code}: {e}")
            return None

    def get_bulk_nineturn(
        self,
        ts_codes: List[str],
        trade_date: str,
        *,
        fallback_per_stock: bool = True,
    ) -> Dict[str, Dict[str, Any]]:
        """批量获取多只股票的神奇九转数据。

        优先尝试单次全量查询（不传 ts_code）；``fallback_per_stock=False`` 时不逐条回退，
        避免策略回测预取触发接口频率超限。
        """
        result: Dict[str, Dict[str, Any]] = {}
        if not self._api:
            return result

        ts_code_set = set(ts_codes)

        # 尝试单次全量查询，按 trade_date 拉取后本地过滤
        try:
            df = self._call_api_with_rate_limit(
                "stk_nineturn", trade_date=trade_date,
            )
            if df is not None and not df.empty:
                for _, row in df.iterrows():
                    r = row.to_dict()
                    tc = r.get("ts_code", "")
                    if tc not in ts_code_set:
                        continue
                    up_count = safe_int(r.get("up_count"), 0)
                    down_count = safe_int(r.get("down_count"), 0)
                    nine_up = safe_int(r.get("nine_up_turn"), 0)
                    nine_down = safe_int(r.get("nine_down_turn"), 0)
                    result[tc] = {
                        "ts_code": tc,
                        "trade_date": r.get("trade_date", trade_date),
                        "up_count": up_count,
                        "down_count": down_count,
                        "nine_up_turn": nine_up,
                        "nine_down_turn": nine_down,
                    }
                logger.info(f"[批量神奇九转] 全量查询 {len(df)} 条，匹配 {len(result)}/{len(ts_codes)} 只")
                return result
        except Exception as e:
            logger.debug(f"[批量神奇九转] 全量查询失败，回退逐条: {e}")

        if not fallback_per_stock:
            return result

        # 回退逐条查询
        for ts_code in ts_codes:
            stock_code = ts_code.split(".")[0] if "." in ts_code else ts_code
            data = self.get_nineturn(stock_code, trade_date)
            if data:
                result[ts_code] = data
        return result

    def get_forecast(self, stock_code: str, end_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """获取券商盈利预测数据 (Tushare report_rc, doc_id=292)。

        返回最新一期卖方研报的盈利预测与目标价。
        """
        if self._api is None:
            return None
        if _is_us_code(stock_code) or _is_hk_market(stock_code):
            return None

        try:
            if end_date is None:
                end_date = self.get_trade_time(early_time='00:00', late_time='19:00')
            if not end_date:
                return None

            ts_code = self._convert_stock_code(stock_code)
            df = self._call_api_with_rate_limit(
                "report_rc", ts_code=ts_code, end_date=end_date,
            )
            if df is not None and not df.empty:
                row = df.iloc[0].to_dict()
                result = {
                    'ts_code': ts_code,
                    'report_date': row.get('report_date', ''),
                    'eps': safe_float(row.get('eps')),
                    'pe': safe_float(row.get('pe')),
                    'roe': safe_float(row.get('roe')),
                    'np': safe_float(row.get('np')),
                    'rating': _translate_rating(row.get('rating', '')),
                    'min_price': safe_float(row.get('min_price')),
                    'max_price': safe_float(row.get('max_price')),
                    'imp_dg': row.get('imp_dg', ''),
                }
                logger.info(f"[盈利预测] {stock_code} rating={result['rating']}, "
                           f"目标价={result['min_price']}~{result['max_price']}")
                return result

        except Exception as e:
            logger.warning(f"[Tushare] 获取盈利预测失败 {stock_code}: {e}")
            return None

    def get_bulk_forecast(self, ts_codes: List[str], end_date: str) -> Dict[str, Dict[str, Any]]:
        """批量获取盈利预测（优先全量查询，失败回退逐条）。

        尝试单次查询 report_rc 不传 ts_code，按 end_date 过滤后本地匹配。
        """
        result: Dict[str, Dict[str, Any]] = {}
        if not self._api:
            return result

        ts_code_set = set(ts_codes)

        try:
            df = self._call_api_with_rate_limit(
                "report_rc", end_date=end_date,
            )
            if df is not None and not df.empty:
                for _, row in df.iterrows():
                    r = row.to_dict()
                    tc = r.get("ts_code", "")
                    if tc not in ts_code_set:
                        continue
                    if tc in result:
                        continue  # 同一只股票多条研报时取第一条
                    result[tc] = {
                        "ts_code": tc,
                        "report_date": r.get("report_date", ""),
                        "eps": safe_float(r.get("eps")),
                        "pe": safe_float(r.get("pe")),
                        "roe": safe_float(r.get("roe")),
                        "np": safe_float(r.get("np")),
                        "rating": _translate_rating(r.get("rating", "")),
                        "min_price": safe_float(r.get("min_price")),
                        "max_price": safe_float(r.get("max_price")),
                        "imp_dg": r.get("imp_dg", ""),
                    }
                logger.info(f"[批量盈利预测] 全量查询 {len(df)} 条，匹配 {len(result)}/{len(ts_codes)} 只")
                return result
        except Exception as e:
            logger.debug(f"[批量盈利预测] 全量查询失败，回退逐条: {e}")

        # 回退逐条查询
        for ts_code in ts_codes:
            stock_code = ts_code.split(".")[0] if "." in ts_code else ts_code
            fc = self.get_forecast(stock_code, end_date=end_date)
            if fc:
                result[ts_code] = fc
        return result

    # ------------------------------------------------------------------
    # Bulk (all-market) methods — for Stock Discovery Engine
    # ------------------------------------------------------------------

    def get_limit_list(
        self, trade_date: Optional[str] = None, limit_type: Optional[str] = None
    ) -> Optional[pd.DataFrame]:
        """获取全市场涨跌停列表 (Tushare limit_list_d, doc_id=298)。

        Args:
            trade_date: 交易日期 (YYYYMMDD)，None=自动解析
            limit_type: 涨跌停类型过滤，U=涨停 D=跌停 Z=炸板，None=全部

        Returns:
            DataFrame indexed by ts_code，包含 limit_times/open_times/pct_chg 等
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="15:30")
            if not trade_date:
                return None

            params: dict = {"trade_date": trade_date}
            if limit_type:
                params["limit_type"] = limit_type

            fields = (
                "ts_code,trade_date,limit_type,limit_times,pct_chg,"
                "open_times,up_stat,limit"
            )
            df = self._call_api_with_rate_limit(
                "limit_list_d", fields=fields, **params,
            )
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                for col in ["limit_times", "open_times"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)
                for col in ["pct_chg"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                logger.info(
                    f"[涨跌停列表] trade_date={trade_date}, {len(df)} 条"
                )
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取涨跌停列表失败: {e}")
            return None

    def get_limit_list_ths(
        self, trade_date: Optional[str] = None
    ) -> Optional[pd.DataFrame]:
        """获取涨跌停列表 (Tushare limit_list_ths, 同花顺龙头挖掘)。

        比 limit_list_d 多: name/price/limit_amount/free_float/turnover_rate/tag 等。
        覆盖涨停池+炸板池+跌停池（limit_type 为中文标签）。

        Returns:
            DataFrame indexed by ts_code，字段已标准化为英文。
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="15:30")
            if not trade_date:
                return None

            df = self._call_api_with_rate_limit(
                "limit_list_ths", trade_date=trade_date,
            )
            if df is None or df.empty:
                return None

            df = df.set_index("ts_code")

            # 标准化字段名
            _RENAME = {
                "open_num": "open_times",
                "limit_amount": "seal_amount",   # 万元
                "free_float": "float_market_cap",
                "tag": "up_stat",
                "turnover": "volume",
            }
            df.rename(columns={k: v for k, v in _RENAME.items() if k in df.columns}, inplace=True)

            # seal_amount 万元→元，与 akshare 对齐
            if "seal_amount" in df.columns:
                df["seal_amount"] = pd.to_numeric(df["seal_amount"], errors="coerce") * 10000

            # limit_type 中文→英文
            if "limit_type" in df.columns:
                _TYPE_MAP = {"涨停池": "U", "炸板池": "Z", "跌停池": "D"}
                df["limit_type"] = df["limit_type"].map(_TYPE_MAP).fillna(df["limit_type"])

            for col in ["open_times"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)
            for col in ["pct_chg", "price", "seal_amount", "float_market_cap",
                        "turnover_rate", "limit_order", "limit_up_suc_rate"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")

            logger.info("[Tushare] limit_list_ths: trade_date=%s, %d 条", trade_date, len(df))
            return df

        except Exception as e:
            logger.warning(f"[Tushare] limit_list_ths 失败: {e}")
            return None

    def get_daily_basic_all(self, trade_date: Optional[str] = None) -> Optional[pd.DataFrame]:
        """获取全市场每日指标 (Tushare daily_basic)。

        提供换手率、量比、PE、PB、总市值等日频指标，用于动量因子。

        Returns:
            DataFrame indexed by ts_code
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="18:00")
            if not trade_date:
                return None

            fields = (
                "ts_code,trade_date,turnover_rate,volume_ratio,pe,pb,total_mv"
            )
            df = self._call_api_with_rate_limit(
                "daily_basic", trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                for col in ["turnover_rate", "volume_ratio", "pe", "pb", "total_mv"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                logger.info(f"[每日指标] trade_date={trade_date}, {len(df)} 条")
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取每日指标失败: {e}")
            return None

    def get_bulk_money_flow(self, trade_date: Optional[str] = None) -> Optional[pd.DataFrame]:
        """获取全市场资金流向 (Tushare moneyflow, doc_id=170)。

        无 ts_code 过滤，返回当日全市场资金流向数据。

        Returns:
            DataFrame indexed by ts_code，含特大单/大单/中单/小单买卖金额
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="18:00")
            if not trade_date:
                return None

            fields = (
                "ts_code,trade_date,buy_elg_amount,sell_elg_amount,"
                "buy_lg_amount,sell_lg_amount,buy_md_amount,sell_md_amount,"
                "buy_sm_amount,sell_sm_amount,net_mf_amount"
            )
            df = self._call_api_with_rate_limit(
                "moneyflow", trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                numeric_cols = [
                    "buy_elg_amount", "sell_elg_amount",
                    "buy_lg_amount", "sell_lg_amount",
                    "buy_md_amount", "sell_md_amount",
                    "buy_sm_amount", "sell_sm_amount",
                    "net_mf_amount",
                ]
                for col in numeric_cols:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                logger.info(f"[全量资金流向] trade_date={trade_date}, {len(df)} 条")
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取全量资金流向失败: {e}")
            return None

    def get_dc_hot(self, trade_date: Optional[str] = None) -> Optional[pd.DataFrame]:
        """获取全市场人气排行 (Tushare dc_hot, 数据板块热点)。

        Returns:
            DataFrame 含 ts_code, name, rank, pct_change, hot, trade_date 等，
            或 None（调用失败时）。
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="19:00")
            if not trade_date:
                return None

            fields = "ts_code,ts_name,rank,pct_change,hot,concept,trade_date,data_type"
            df = self._call_api_with_rate_limit(
                "dc_hot", trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                df = df[df["data_type"] == "A股市场"].copy()
                df = df.rename(columns={"ts_name": "name"})
                df["rank"] = pd.to_numeric(df["rank"], errors="coerce")
                df["pct_change"] = pd.to_numeric(df["pct_change"], errors="coerce")
                logger.info(
                    "[Tushare] dc_hot trade_date=%s, %d 条 A股人气数据",
                    trade_date, len(df),
                )
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取 dc_hot 失败: {e}")
            return None

    def get_bulk_hm_detail(self, trade_date: Optional[str] = None) -> Optional[pd.DataFrame]:
        """获取全市场游资交易明细 (Tushare hm_detail, doc_id=312)。

        返回游资每日买卖明细，含游资名称和关联机构。

        Returns:
            DataFrame indexed by ts_code
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="19:00")
            if not trade_date:
                return None

            fields = "ts_code,trade_date,ts_name,buy_amount,sell_amount,net_amount,hm_name,hm_orgs"
            df = self._call_api_with_rate_limit(
                "hm_detail", trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                for col in ["buy_amount", "sell_amount", "net_amount"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                logger.info(f"[hm_detail] trade_date={trade_date}, {len(df)} 条")
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取hm_detail失败: {e}")
            return None

    def get_bulk_margin_detail(self, trade_date: Optional[str] = None) -> Optional[pd.DataFrame]:
        """获取全市场融资融券明细 (Tushare margin_detail, doc_id=59)。

        默认取最新可用交易日。

        Returns:
            DataFrame indexed by ts_code
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_dates = self._get_trade_dates()
                trade_date = (
                    self._pick_trade_date(trade_dates, use_today=True)
                    if trade_dates else None
                )
            if not trade_date:
                return None

            fields = "ts_code,trade_date,rzye,rzmre,rzche,rqye,rqmcl,rqchl,rqyl"
            df = self._call_api_with_rate_limit(
                "margin_detail", trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                for col in ["rzye", "rzmre", "rzche", "rqye", "rqmcl", "rqchl", "rqyl"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                logger.info(f"[全量融资融券] trade_date={trade_date}, {len(df)} 条")
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取全量融资融券失败: {e}")
            return None

    def get_bulk_margin_detail_range(
        self, start_date: str, end_date: str
    ) -> Optional[pd.DataFrame]:
        """获取多日全市场融资融券明细。

        逐日调用 margin_detail（单日约 5000 条，多日会超 6000 行限制）。
        返回合并后的 DataFrame，索引为 ts_code，含 trade_date 列。
        """
        if self._api is None:
            return None

        trade_dates = self._get_trade_dates(end_date=end_date, start_date=start_date)
        if not trade_dates:
            return None

        # 取 start_date~end_date 范围内的交易日
        target_dates = [d for d in trade_dates if start_date <= d <= end_date]
        if not target_dates:
            logger.warning(f"[融资融券] 日期范围 {start_date}~{end_date} 无交易日")
            return None

        fields = "ts_code,trade_date,rzye,rzmre,rzche,rqye,rqmcl,rqchl,rqyl"
        frames = []
        for td in target_dates:
            try:
                df = self._call_api_with_rate_limit(
                    "margin_detail", trade_date=td, fields=fields,
                )
                if df is not None and not df.empty:
                    frames.append(df)
            except Exception as e:
                logger.warning(f"[融资融券] 拉取 {td} 失败: {e}")

        if not frames:
            return None

        result = pd.concat(frames, ignore_index=True)
        result = result.set_index("ts_code")
        for col in ["rzye", "rzmre", "rzche", "rqye", "rqmcl", "rqchl", "rqyl"]:
            if col in result.columns:
                result[col] = pd.to_numeric(result[col], errors="coerce")
        logger.info(
            f"[全量融资融券] {start_date}~{end_date}, "
            f"{len(target_dates)} 日, {len(result)} 条"
        )
        return result

    def get_bulk_cyq_perf(self, trade_date: Optional[str] = None) -> Optional[pd.DataFrame]:
        """获取全市场筹码胜率数据 (Tushare cyq_perf, doc_id=293)。

        Returns:
            DataFrame indexed by ts_code，含 winner_rate/cost_*pct/weight_avg
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="19:00")
            if not trade_date:
                return None

            df = self._call_api_with_rate_limit(
                "cyq_perf", trade_date=trade_date,
            )
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                numeric_cols = [
                    "winner_rate", "cost_5pct", "cost_15pct", "cost_50pct",
                    "cost_85pct", "cost_95pct", "weight_avg", "his_low", "his_high",
                ]
                for col in numeric_cols:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                logger.info(f"[全量筹码胜率] trade_date={trade_date}, {len(df)} 条")
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取全量筹码胜率失败: {e}")
            return None

    def get_bulk_stk_factor(self, trade_date: Optional[str] = None) -> Optional[pd.DataFrame]:
        """获取全市场技术面因子 (Tushare stk_factor_pro, doc_id=328)。

        返回 MACD/RSI/KDJ/BOLL/CCI/ATR/MA 全套预计算指标（前复权口径）。
        """
        if self._api is None:
            return None

        try:
            if trade_date is None:
                trade_date = self.get_trade_time(early_time="00:00", late_time="18:00")
            if not trade_date:
                return None

            fields = (
                "ts_code,trade_date,"
                "close_qfq,macd_dif_qfq,macd_dea_qfq,macd_qfq,"
                "rsi_qfq_6,rsi_qfq_12,rsi_qfq_24,"
                "kdj_k_qfq,kdj_d_qfq,kdj_j_qfq,"
                "boll_upper_qfq,boll_mid_qfq,boll_lower_qfq,cci_qfq,vol,"
                "atr_qfq,ma_qfq_5,ma_qfq_10,ma_qfq_20,ma_qfq_60"
            )
            df = self._call_api_with_rate_limit(
                "stk_factor_pro", trade_date=trade_date, fields=fields,
            )
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                numeric_cols = [
                    "close_qfq", "macd_dif_qfq", "macd_dea_qfq", "macd_qfq",
                    "rsi_qfq_6", "rsi_qfq_12", "rsi_qfq_24",
                    "kdj_k_qfq", "kdj_d_qfq", "kdj_j_qfq",
                    "boll_upper_qfq", "boll_mid_qfq", "boll_lower_qfq",
                    "cci_qfq", "vol",
                    "atr_qfq", "ma_qfq_5", "ma_qfq_10", "ma_qfq_20", "ma_qfq_60",
                ]
                for col in numeric_cols:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                logger.info(f"[全量技术面] trade_date={trade_date}, {len(df)} 条")

                # 写入 DB 缓存以积累历史技术指标（fail-open：写入失败不影响主流程）
                try:
                    self._cache_bulk_stk_factor(df, trade_date)
                except Exception:
                    pass

                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取全量技术面失败: {e}")
            return None

    def _cache_bulk_stk_factor(self, df: pd.DataFrame, trade_date: str) -> None:
        """将全量 stk_factor_pro 写入 DB 缓存。"""
        try:
            from datetime import datetime as _dt
            from src.storage import DatabaseManager, StockTechIndicator
            db = DatabaseManager.get_instance()
            trade_dt = _dt.strptime(trade_date, '%Y%m%d').date()
            now = _dt.now()

            records = []
            for ts_code, row in df.iterrows():
                bare_code = str(ts_code).split('.')[0].zfill(6)
                records.append({
                    'code': bare_code,
                    'date': trade_dt,
                    'close_qfq': safe_float(row.get('close_qfq')),
                    'macd_dif': safe_float(row.get('macd_dif_qfq')),
                    'macd_dea': safe_float(row.get('macd_dea_qfq')),
                    'macd': safe_float(row.get('macd_qfq')),
                    'rsi_6': safe_float(row.get('rsi_qfq_6')),
                    'rsi_12': safe_float(row.get('rsi_qfq_12')),
                    'rsi_24': safe_float(row.get('rsi_qfq_24')),
                    'kdj_k': safe_float(row.get('kdj_k_qfq')),
                    'kdj_d': safe_float(row.get('kdj_d_qfq')),
                    'kdj_j': safe_float(row.get('kdj_j_qfq')),
                    'boll_upper': safe_float(row.get('boll_upper_qfq')),
                    'boll_mid': safe_float(row.get('boll_mid_qfq')),
                    'boll_lower': safe_float(row.get('boll_lower_qfq')),
                    'cci': safe_float(row.get('cci_qfq')),
                    'atr': safe_float(row.get('atr_qfq')),
                    'ma5': safe_float(row.get('ma_qfq_5')),
                    'ma10': safe_float(row.get('ma_qfq_10')),
                    'ma20': safe_float(row.get('ma_qfq_20')),
                    'ma60': safe_float(row.get('ma_qfq_60')),
                    'vol': safe_float(row.get('vol')),
                    'created_at': now,
                    'updated_at': now,
                })

            with db.session_scope() as session:
                from sqlalchemy.dialects.sqlite import insert as sqlite_insert
                _CHUNK = 50
                for i in range(0, len(records), _CHUNK):
                    chunk = records[i : i + _CHUNK]
                    stmt = sqlite_insert(StockTechIndicator).values(chunk)
                    excluded = stmt.excluded
                    session.execute(
                        stmt.on_conflict_do_update(
                            index_elements=['code', 'date'],
                            set_={
                                'close_qfq': excluded.close_qfq,
                                'macd_dif': excluded.macd_dif,
                                'macd_dea': excluded.macd_dea,
                                'macd': excluded.macd,
                                'rsi_6': excluded.rsi_6,
                                'rsi_12': excluded.rsi_12,
                                'rsi_24': excluded.rsi_24,
                                'kdj_k': excluded.kdj_k,
                                'kdj_d': excluded.kdj_d,
                                'kdj_j': excluded.kdj_j,
                                'boll_upper': excluded.boll_upper,
                                'boll_mid': excluded.boll_mid,
                                'boll_lower': excluded.boll_lower,
                                'cci': excluded.cci,
                                'atr': excluded.atr,
                                'ma5': excluded.ma5,
                                'ma10': excluded.ma10,
                                'ma20': excluded.ma20,
                                'ma60': excluded.ma60,
                                'vol': excluded.vol,
                                'updated_at': excluded.updated_at,
                            },
                        )
                    )
            logger.info(f"[全量技术面缓存] 已写入 {len(records)} 条到 stock_tech_indicator")
        except Exception as e:
            logger.debug(f"[全量技术面缓存] 写入失败（fail-open）: {e}")

    def get_adj_factor_history(
        self, ts_code: str, start_date: Optional[str] = None, end_date: Optional[str] = None
    ) -> Optional[pd.DataFrame]:
        """获取单只股票的复权因子历史 (Tushare adj_factor)。

        返回 DataFrame with columns: ts_code, trade_date, adj_factor。
        adj_factor: Tushare 复权因子；后复权 hfq = unadj × adj_factor，前复权 qfq = unadj × adj_factor / adj_latest。
        """
        if self._api is None:
            return None

        try:
            kwargs = {"ts_code": ts_code}
            if start_date:
                kwargs["start_date"] = start_date
            if end_date:
                kwargs["end_date"] = end_date
            df = self._call_api_with_rate_limit("adj_factor", **kwargs)
            if df is not None and not df.empty:
                df["adj_factor"] = pd.to_numeric(df["adj_factor"], errors="coerce")
                logger.debug(f"[复权因子] {ts_code}: {len(df)} 条 ({start_date}~{end_date})")
                return df
            return None
        except Exception as e:
            logger.warning(f"[Tushare] 获取复权因子失败 {ts_code}: {e}")
            return None

    def fetch_and_save_adj_factors(
        self, stock_codes: list, start_date: str, end_date: str
    ) -> int:
        """全市场拉取复权因子（逐日批量，不传 ts_code）。

        对 start_date ~ end_date 区间内的每个交易日，调用一次
        pro.query('adj_factor', trade_date=...) 全量拉取，upsert 入库。
        stock_codes 参数保留接口兼容，实际未使用（全市场拉取）。
        """
        from src.storage import DatabaseManager

        db = DatabaseManager.get_instance()

        trade_dates = self._get_adj_trade_dates(start_date, end_date)
        if not trade_dates:
            logger.warning("[复权因子] 无交易日 %s ~ %s", start_date, end_date)
            return 0

        total = 0
        for i, td in enumerate(trade_dates):
            try:
                df = self.get_adj_factor_by_date(td)
                if df is None or df.empty:
                    logger.warning("[复权因子] %s 无数据，跳过", td)
                    continue

                out = df[["trade_date", "adj_factor"]].copy()
                out["ts_code"] = df.get("ts_code", pd.Series(dtype=str))
                out["code"] = out["ts_code"].astype(str).str[:6].str.strip().str.zfill(6)
                saved = db.upsert_adj_factors(out)
                total += saved

                if (i + 1) % 50 == 0 or i == 0:
                    logger.info("[复权因子] 进度: %d/%d (%s), 累计 %d 条", i + 1, len(trade_dates), td, total)
            except Exception as e:
                logger.warning("[复权因子] %s 失败: %s", td, e)
                continue

        logger.info("[复权因子] 完成: %d 天, 累计写入 %d 条", len(trade_dates), total)
        return total

    def _get_adj_trade_dates(self, start_date: str, end_date: str) -> list:
        """获取 start_date ~ end_date 之间的交易日列表。"""
        try:
            df = self._call_api_with_rate_limit(
                "trade_cal", exchange="SSE", start_date=start_date, end_date=end_date,
                is_open="1", fields="cal_date"
            )
            if df is not None and not df.empty:
                return sorted(df["cal_date"].astype(str).tolist())
        except Exception:
            pass

        from datetime import date as _date_cls, timedelta
        d0 = _date_cls(int(start_date[:4]), int(start_date[4:6]), int(start_date[6:8]))
        d1 = _date_cls(int(end_date[:4]), int(end_date[4:6]), int(end_date[6:8]))
        dates = []
        d = d0
        while d <= d1:
            if d.weekday() < 5:
                dates.append(d.strftime("%Y%m%d"))
            d += timedelta(days=1)
        return dates

    def get_adj_factor_by_date(self, trade_date: str) -> Optional[pd.DataFrame]:
        """获取全市场某日的复权因子 (Tushare adj_factor，不传 ts_code)。

        返回 DataFrame with columns: ts_code, trade_date, adj_factor。
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit("adj_factor", trade_date=trade_date)
            if df is not None and not df.empty:
                df["adj_factor"] = pd.to_numeric(df["adj_factor"], errors="coerce")
                logger.debug("[复权因子] %s: %d 条", trade_date, len(df))
                return df
            return None
        except Exception as e:
            logger.warning("[Tushare] 获取全市场复权因子失败 %s: %s", trade_date, e)
            return None

    def get_sector_constituents(self, index_code: str) -> Optional[pd.DataFrame]:
        """获取板块/行业成分股 (Tushare index_member)。

        Args:
            index_code: 指数代码，如 "399967.SZ"(中证军工)

        Returns:
            DataFrame indexed by con_code (成分股 ts_code)
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "index_member", index_code=index_code,
                fields="index_code,con_code",
            )
            if df is not None and not df.empty:
                df = df.set_index("con_code")
                logger.info(f"[板块成分] {index_code}: {len(df)} 只")
                return df
            return None

        except Exception as e:
            logger.warning(f"[Tushare] 获取板块成分失败 {index_code}: {e}")
            return None


    def get_stk_surv(self, start_date: str, end_date: str) -> Optional[pd.DataFrame]:
        """机构调研 (doc_id 275)"""
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "stk_surv",
                start_date=start_date,
                end_date=end_date,
            )
            if df is None or df.empty:
                return None
            return df
        except Exception as e:
            logger.warning(f"[Tushare] 获取机构调研数据失败: {e}")
            return None

    def get_repurchase(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Optional[pd.DataFrame]:
        """获取上市公司回购数据 (Tushare repurchase, doc_id 124)。

        支持按公告日期筛选历史回购记录。无参数时返回近年 2000 条。

        Args:
            start_date: 公告开始日期 (YYYYMMDD)
            end_date: 公告结束日期 (YYYYMMDD)

        Returns:
            DataFrame indexed by ts_code，含 ann_date/end_date/proc/vol/amount/high_limit/low_limit
        """
        if self._api is None:
            return None

        try:
            kwargs = {}
            if end_date:
                kwargs["end_date"] = end_date
            if start_date:
                kwargs["start_date"] = start_date

            df = self._call_api_with_rate_limit("repurchase", **kwargs)
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                for col in ["vol", "amount", "high_limit", "low_limit"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                # 兼容方案：以接口实际返回为准，自动检测单位并归一化。
                # Tushare 文档写 amount 万元/vol 万股，但实际 API 返回 元/股（未文档化）。
                # 通过数量级自动判定：若 API 未来修复对齐文档，检测逻辑自动适应。
                if "amount" in df.columns:
                    nonzero_a = df["amount"][df["amount"] > 0]
                    if len(nonzero_a) > 0:
                        if nonzero_a.median() > 1e5:
                            # 中位数 > 10万元 → API 返回的是元，归一化到万元
                            df["amount"] = df["amount"] / 1e4
                if "vol" in df.columns:
                    nonzero_v = df["vol"][df["vol"] > 0]
                    if len(nonzero_v) > 0:
                        if nonzero_v.median() > 1e4:
                            # 中位数 > 1万股 → API 返回的是股，归一化到万股
                            df["vol"] = df["vol"] / 1e4
                logger.info(
                    "[Tushare] 回购数据 start=%s end=%s → %d 条",
                    start_date or "none", end_date or "none", len(df),
                )
                return df
            return None
        except Exception as e:
            logger.warning(f"[Tushare] 获取回购数据失败: {e}")
            return None

    def get_broker_recommend(self, month: str) -> Optional[pd.DataFrame]:
        """获取券商月度金股推荐 (Tushare broker_recommend, doc_id 267)。

        Args:
            month: 月份 YYYYMM，如 "202605"

        Returns:
            DataFrame (ts_code 为 index)，含 month/broker/name 列；失败或为空时返回 None
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit("broker_recommend", month=month)
            if df is not None and not df.empty:
                df = df.set_index("ts_code")
                expected_cols = ["month", "broker", "name"]
                df = df[[c for c in expected_cols if c in df.columns]]
                logger.info(
                    "[Tushare] 券商金股 month=%s → %d 条, %d 家券商",
                    month, len(df), df["broker"].nunique() if "broker" in df.columns else 0,
                )
                return df
            return None
        except Exception as e:
            logger.warning(f"[Tushare] 获取券商金股失败: {e}")
            return None


if __name__ == "__main__":
    # 测试代码
    logging.basicConfig(level=logging.DEBUG)
    
    fetcher = TushareFetcher.get_instance()
    
    try:
        # 测试历史数据
        df = fetcher.get_daily_data('600519')  # 茅台
        print(f"获取成功，共 {len(df)} 条数据")
        print(df.tail())
        
        # 测试股票名称
        name = fetcher.get_stock_name('600519')
        print(f"股票名称: {name}")
        
    except Exception as e:
        print(f"获取失败: {e}")

    # 测试市场统计
    print("\n" + "=" * 50)
    print("Testing get_market_stats (tushare)")
    print("=" * 50)
    try:
        stats = fetcher.get_market_stats()
        if stats:
            print(f"Market Stats successfully computed:")
            print(f"Up: {stats['up_count']} (Limit Up: {stats['limit_up_count']})")
            print(f"Down: {stats['down_count']} (Limit Down: {stats['limit_down_count']})")
            print(f"Flat: {stats['flat_count']}")
            print(f"Total Amount: {stats['total_amount']:.2f} 亿 (Yi)")
        else:
            print("Failed to compute market stats.")
    except Exception as e:
        print(f"Failed to compute market stats: {e}")


    # ============================================================
    # Tushare 大模型语料专题数据（doc_id 142 系列）
    # 新闻/公告/互动问答，需单独开通权限
    # ============================================================

    def get_news_flash(
        self, ts_code: str, start_date: str, end_date: str, limit: int = 50
    ) -> Optional[pd.DataFrame]:
        """
        新闻快讯 (doc_id 143)
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "news_flash",
                ts_code=ts_code,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            if df is None or df.empty:
                return None
            for col in ["datetime", "title"]:
                if col not in df.columns:
                    logger.warning(f"[Tushare] news_flash 缺少列 {col}")
                    return None
            return df
        except Exception as e:
            logger.warning(f"[Tushare] 获取新闻快讯失败: {e}")
            return None

    def get_announcements(
        self, ts_code: str, start_date: str, end_date: str, limit: int = 30
    ) -> Optional[pd.DataFrame]:
        """
        上市公司公告 (doc_id 176)
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "disclosure",
                ts_code=ts_code,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            if df is None or df.empty:
                return None
            for col in ["ann_date", "title"]:
                if col not in df.columns:
                    logger.warning(f"[Tushare] disclosure 缺少列 {col}")
                    return None
            return df
        except Exception as e:
            logger.warning(f"[Tushare] 获取公告失败: {e}")
            return None

    def get_sqe_info(self, ts_code: str, start_date: str, end_date: str, limit: int = 20) -> Optional[pd.DataFrame]:
        """
        上证e互动问答 (doc_id 366)
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "sqe_info",
                ts_code=ts_code,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            return df if df is not None and not df.empty else None
        except Exception as e:
            logger.warning(f"[Tushare] 获取上证e互动失败: {e}")
            return None

    def get_sze_info(self, ts_code: str, start_date: str, end_date: str, limit: int = 20) -> Optional[pd.DataFrame]:
        """
        深证易互动问答 (doc_id 367)
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "sze_info",
                ts_code=ts_code,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            return df if df is not None and not df.empty else None
        except Exception as e:
            logger.warning(f"[Tushare] 获取深证易互动失败: {e}")
            return None

    def get_research_report(self, ts_code: str, start_date: str, end_date: str, limit: int = 20) -> Optional[pd.DataFrame]:
        """
        券商研报 (doc_id 415)
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "research_report",
                ts_code=ts_code,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            if df is None or df.empty:
                return None
            for col in ["pub_date", "title"]:
                if col not in df.columns:
                    logger.warning(f"[Tushare] research_report 缺少列 {col}")
                    return None
            return df
        except Exception as e:
            logger.warning(f"[Tushare] 获取研报失败: {e}")
            return None

    def get_policy_news(self, start_date: str, end_date: str, limit: int = 50) -> Optional[pd.DataFrame]:
        """
        国家政策库 (doc_id 406)
        """
        if self._api is None:
            return None

        try:
            df = self._call_api_with_rate_limit(
                "policy_news",
                start_date=start_date,
                end_date=end_date,
                limit=limit,
            )
            if df is None or df.empty:
                return None
            return df
        except Exception as e:
            logger.warning(f"[Tushare] 获取政策库失败: {e}")
            return None

    def sync_all_daily(
        self,
        trade_date: str,
        lookback_calendar_days: int = 75,
    ) -> List[pd.DataFrame]:
        """全市场日线数据同步 — 按交易日批量拉取。

        Tushare daily 接口不传 ts_code 仅传 trade_date 即可一次获取全市场日线。
        每个交易日 1 次 API 调用，而非每只股票 1 次。
        """
        from datetime import datetime as dt, timedelta
        end_dt = dt.strptime(trade_date, "%Y%m%d")
        start_dt = end_dt - timedelta(days=lookback_calendar_days)
        ts_start = start_dt.strftime("%Y%m%d")
        ts_end = end_dt.strftime("%Y%m%d")

        try:
            cal_df = self._api.trade_cal(exchange='SSE', start_date=ts_start, end_date=ts_end, is_open='1')
            trade_dates = sorted(cal_df['cal_date'].astype(str).tolist()) if cal_df is not None and not cal_df.empty else []
        except Exception:
            trade_dates = []
        if not trade_dates:
            trade_dates = [(start_dt + timedelta(days=i)).strftime("%Y%m%d") for i in range(lookback_calendar_days + 1)]

        logger.info("[sync_all_daily] 开始同步全市场日线: %d 个交易日 (%s ~ %s)", len(trade_dates), trade_dates[0], trade_dates[-1])

        results: List[pd.DataFrame] = []
        errors = 0
        call_count = 0
        minute_start = time.time()

        for td in trade_dates:
            try:
                df = self._api.daily(trade_date=td)
                call_count += 1
                self._call_count += 1
                self._minute_start = self._minute_start or minute_start
                self._check_rate_limit()

                if call_count >= 150:
                    elapsed = time.time() - minute_start
                    if elapsed < 60:
                        time.sleep(60 - elapsed + 1)
                    minute_start = time.time()
                    call_count = 0

                if df is not None and not df.empty:
                    results.append(df)
            except Exception as e:
                errors += 1
                if errors <= 3:
                    logger.debug("[sync_all_daily] trade_date=%s 失败: %s", td, e)

        logger.info("[sync_all_daily] 完成: %d 个交易日成功, %d 失败, %d 条日线",
                    len(results), errors, sum(len(r) for r in results))
        return results
    try:
        chip = fetcher.get_chip_distribution('600519')  # 茅台
    except Exception as e:
        print(f"[筹码分布] 获取失败: {e}")

    # 测试行业板块排名
    print("\n" + "=" * 50)
    print("测试行业板块排名获取")
    print("=" * 50)
    try:
        rankings = fetcher.get_sector_rankings(n=5)
        if rankings:
            top, bottom = rankings
            print("涨幅榜 Top 5:")
            for sector in top:
                print(f"{sector['name']}: {sector['change_pct']}%")
            print("\n跌幅榜 Top 5:")
            for sector in bottom:
                print(f"{sector['name']}: {sector['change_pct']}%")
        else:
            print("未获取到行业板块排名数据")
    except Exception as e:
        print(f"[行业板块排名] 获取失败: {e}")

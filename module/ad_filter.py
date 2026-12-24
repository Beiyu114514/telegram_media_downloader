"""Layered, explainable advertisement filter with scoring and safe regexes."""

from __future__ import annotations

import re
import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional
from urllib.parse import urlparse

AD_MODES: dict[str, Optional[int]] = {
    "off": None,
    "lenient": 6,
    "balanced": 4,
    "strict": 2,
}
AD_ACTIONS = ("skip", "strip")
DEFAULT_AD_MODE = "balanced"
DEFAULT_AD_ACTION = "skip"
MAX_TEXT_SCAN_LENGTH = 4096
MAX_REGEX_LENGTH = 256
MAX_CUSTOM_RULES = 200
_HARD_SCORE = 100


def _parse_brace_quantifier(pattern: str, idx: int) -> tuple[bool, bool, int]:
    """Parse ``{m,n}`` at ``idx`` returning ``(is_quant, is_repeating, end_idx)``."""
    close = pattern.find("}", idx + 1)
    if close == -1:
        return False, False, idx
    body = pattern[idx + 1 : close]
    if not body:
        return False, False, idx
    parts = body.split(",")
    if len(parts) == 1:
        if not parts[0].isdigit():
            return False, False, idx
        count = int(parts[0])
        return True, count > 1, close
    if (
        len(parts) == 2
        and (parts[0] == "" or parts[0].isdigit())
        and (parts[1] == "" or parts[1].isdigit())
    ):
        if parts[0] == "" and parts[1] == "":
            return False, False, idx
        upper = int(parts[1]) if parts[1] else None
        is_rep = upper is None or upper > 1
        return True, is_rep, close
    return False, False, idx


def _skip_group_header(pattern: str, idx: int) -> tuple[bool, int]:
    """Skip ``(?...)`` group header after ``(``; return ``(is_backref, next_idx)``."""
    length = len(pattern)
    if idx >= length or pattern[idx] != "?":
        return False, idx
    idx += 1
    if idx >= length:
        return False, idx
    ch = pattern[idx]
    if ch == "<":
        idx += 1
        if idx < length and pattern[idx] in ("=", "!"):
            return False, idx + 1
        return False, idx
    if ch == "P":
        idx += 1
        if idx < length and pattern[idx] == "<":
            end_name = pattern.find(">", idx + 1)
            return False, (end_name + 1 if end_name != -1 else idx)
        if idx < length and pattern[idx] == "=":
            return True, idx + 1
        return False, idx
    if ch in (":", "=", "!"):
        return False, idx + 1
    while idx < length and pattern[idx] in "aiLmsux-":
        idx += 1
    if idx < length and pattern[idx] == ":":
        idx += 1
    return False, idx


def _parse_group_close_quantifier(pattern: str, idx: int) -> tuple[bool, bool, int]:
    """Parse optional quantifier right after ``)`` -> ``(is_rep, is_opt, advance)``."""
    next_ch = pattern[idx + 1] if idx + 1 < len(pattern) else ""
    if next_ch in ("+", "*"):
        return True, False, 2
    if next_ch == "?":
        return False, True, 2
    if next_ch == "{":
        is_q, is_rep, end_brace = _parse_brace_quantifier(pattern, idx + 1)
        if is_q:
            return is_rep, not is_rep, end_brace - idx + 1
    return False, False, 1


def _has_redos_risk(pattern: str) -> bool:
    """Detect catastrophic/polynomial backtracking patterns (ReDoS risk)."""
    # pylint: disable=too-many-branches,too-many-statements
    in_class = False
    escaped = False
    stack: list[dict[str, Any]] = [
        {"has_quant": False, "has_alt": False, "prev_unbounded": False}
    ]
    unbounded_wildcards = 0
    last_atom_was_dot = False
    last_token_was_quant = False
    idx = 0
    length = len(pattern)
    while idx < length:
        ch = pattern[idx]
        if escaped:
            if not in_class and ch in "123456789":
                return True
            escaped = False
            last_atom_was_dot = False
            last_token_was_quant = False
            idx += 1
            continue
        if ch == "\\":
            escaped = True
            idx += 1
            continue
        if ch == "[" and not in_class:
            in_class = True
            idx += 1
            continue
        if ch == "]" and in_class:
            in_class = False
            nxt = pattern[idx + 1] if idx + 1 < length else ""
            if nxt not in ("+", "*", "{"):
                stack[-1]["prev_unbounded"] = False
            last_atom_was_dot = False
            last_token_was_quant = False
            idx += 1
            continue
        if in_class:
            idx += 1
            continue
        if ch == "(":
            stack.append(
                {"has_quant": False, "has_alt": False, "prev_unbounded": False}
            )
            last_atom_was_dot = False
            last_token_was_quant = False
            is_backref, idx = _skip_group_header(pattern, idx + 1)
            if is_backref:
                return True
            continue
        if ch == ")" and len(stack) > 1:
            group = stack.pop()
            is_rep, is_opt, advance = _parse_group_close_quantifier(pattern, idx)
            if is_rep and (
                group["has_quant"] or group["has_alt"] or stack[-1]["prev_unbounded"]
            ):
                return True
            if is_rep or is_opt or group["has_quant"]:
                stack[-1]["has_quant"] = True
            stack[-1]["prev_unbounded"] = is_rep
            last_atom_was_dot = False
            last_token_was_quant = is_rep or is_opt
            idx += advance
            continue
        if ch == "|":
            stack[-1]["has_alt"] = True
            stack[-1]["prev_unbounded"] = False
            last_atom_was_dot = False
            last_token_was_quant = False
            idx += 1
            continue
        if ch in "+*":
            stack[-1]["has_quant"] = True
            if stack[-1]["prev_unbounded"]:
                return True
            stack[-1]["prev_unbounded"] = True
            if last_atom_was_dot:
                unbounded_wildcards += 1
                if unbounded_wildcards >= 4:
                    return True
            last_atom_was_dot = False
            last_token_was_quant = True
            idx += 1
            continue
        if ch == "?":
            if not last_token_was_quant:
                stack[-1]["has_quant"] = True
                stack[-1]["prev_unbounded"] = False
            last_atom_was_dot = False
            last_token_was_quant = True
            idx += 1
            continue
        if ch == "{":
            is_q, is_rep, end_brace = _parse_brace_quantifier(pattern, idx)
            if is_q:
                stack[-1]["has_quant"] = True
                if is_rep and stack[-1]["prev_unbounded"]:
                    return True
                stack[-1]["prev_unbounded"] = is_rep
                if is_rep and last_atom_was_dot:
                    unbounded_wildcards += 1
                    if unbounded_wildcards >= 4:
                        return True
                last_atom_was_dot = False
                last_token_was_quant = True
                idx = end_brace + 1
                continue
        nxt = pattern[idx + 1] if idx + 1 < length else ""
        if not (
            nxt in ("+", "*")
            or (nxt == "{" and _parse_brace_quantifier(pattern, idx + 1)[1])
        ):
            stack[-1]["prev_unbounded"] = False
        last_atom_was_dot = ch == "."
        last_token_was_quant = False
        idx += 1
    return False


_NESTED_QUANTIFIER_RE = re.compile(r"\([^)]*[+*][^)]*\)[+*?{]")

# Built-in rule packs: (rule_id, score, compiled_regex, description)
AD_RULE_PACKS: dict[str, dict[str, Any]] = {
    "tg_promo": {
        "label_key": "tg_promo",
        "default_enabled": True,
        "rules": (
            (
                "tg_invite_link",
                3,
                re.compile(
                    r"(?:https?://)?t\.me/(?:\+|joinchat/)[A-Za-z0-9_-]{6,}", re.I
                ),
                "Telegram invite link",
            ),
            (
                "tg_promo_cta",
                2,
                re.compile(
                    r"(?:点击加入|进群领取|关注频道|订阅频道|私聊客服|加入我们|"
                    r"join\s+(?:our|the)\s+(?:channel|group)|"
                    r"subscribe\s+(?:now|to\s+channel)|"
                    r"подписывайся|переходи\s+в\s+канал)",
                    re.I,
                ),
                "Channel promotion call-to-action",
            ),
            (
                "tg_promo_bot",
                2,
                re.compile(r"@[A-Za-z0-9_]{2,}(?:bot)\b", re.I),
                "Mentioned Telegram bot",
            ),
        ),
    },
    "sponsor_marker": {
        "label_key": "sponsor_marker",
        "default_enabled": True,
        "rules": (
            (
                "sponsor_tag",
                4,
                re.compile(
                    r"(?:"
                    r"#(?:(?:ad|ads|sponsored|promo)(?![A-Za-z0-9_])|广告|推广|赞助)|"
                    r"\[(?:广告|赞助|推广|sponsored|paid\s+promotion)\]|"
                    r"(?<![A-Za-z0-9_])(?:sponsored|paid\s+promotion)(?![A-Za-z0-9_])|"
                    r"广告位招租|商务合作|合作联系|推广合作|"
                    r"(?<!\w)реклама(?!\w)"
                    r")",
                    re.I,
                ),
                "Explicit ad or sponsorship marker",
            ),
        ),
    },
    "gambling_adult_scam": {
        "label_key": "gambling_adult_scam",
        "default_enabled": True,
        "rules": (
            (
                "gambling_scam_terms",
                4,
                re.compile(
                    r"(?:棋牌|博彩|菠菜|首存|彩金|下注|赔率|赌球|电子游艺|百人牛牛|"
                    r"刷单|日赚|兼职日结|代充|低价会员|永久会员|秒到账|包赔|"
                    r"(?<!\w)(?:casino|betting|jackpot|free\s+usdt|crypto\s+giveaway|"
                    r"airdrop\s+claim|forex\s+signal|казино|ставки)(?!\w))",
                    re.I,
                ),
                "High-confidence spam/gambling/scam terms",
            ),
        ),
    },
    "commercial_url": {
        "label_key": "commercial_url",
        "default_enabled": True,
        "rules": (
            (
                "short_url",
                2,
                re.compile(
                    r"https?://(?:bit\.ly|tinyurl\.com|t\.cn|dwz\.cn|cutt\.ly|"
                    r"is\.gd|shorturl\.at|reurl\.cc|soo\.gd)/\S+",
                    re.I,
                ),
                "Shortened commercial URL",
            ),
            (
                "promo_query_url",
                2,
                re.compile(
                    r"https?://\S+[?&](?:(?:aff|invite|promo|utm_campaign)(?:=|&|\s|$)|"
                    r"ref=[A-Za-z0-9_-]{6,}(?=&|\s|$))",
                    re.I,
                ),
                "Affiliate or referral URL parameter",
            ),
        ),
    },
    "inline_promo_buttons": {
        "label_key": "inline_promo_buttons",
        "default_enabled": True,
        "rules": (),  # evaluated structurally against reply_markup
    },
}

DEFAULT_ENABLED_PACKS = tuple(
    pack_id for pack_id, meta in AD_RULE_PACKS.items() if meta["default_enabled"]
)

_BUTTON_TEXT_RE = re.compile(
    r"(?:加入|进群|关注|订阅|领取|购买|充值|开户|合作|广告|推广|频道|"
    r"join|subscribe|claim|buy|sponsor|promo|casino|channel|bot)",
    re.I,
)
_BUTTON_URL_RE = re.compile(
    r"(?:t\.me/(?:\+|joinchat/)|[?&](?:ref|aff|invite|promo)=|"
    r"(?:^|//|\.)(?:bit\.ly|tinyurl\.com|t\.cn|dwz\.cn)(?:/|$))",
    re.I,
)


def _clean_str_list(values: Optional[Iterable[Any]], limit: int = MAX_CUSTOM_RULES):
    """Trim, deduplicate, and bound a list of rule strings."""
    result: list[str] = []
    seen: set[str] = set()
    for raw in values or ():
        text = str(raw).strip()
        if not text or text in seen:
            continue
        seen.add(text)
        result.append(text[:500])
        if len(result) >= limit:
            break
    return result


def validate_safe_regex(pattern: str) -> tuple[bool, Optional[str]]:
    """Compile-check a regex and guard against catastrophic backtracking."""
    if not pattern:
        return False, "regex must not be empty"
    if len(pattern) > MAX_REGEX_LENGTH:
        return False, f"regex must be at most {MAX_REGEX_LENGTH} characters"
    if _has_redos_risk(pattern):
        return False, "regex contains nested or alternating quantifiers (ReDoS risk)"
    try:
        re.compile(pattern, re.IGNORECASE)
    except re.error as exc:
        return False, f"invalid regex: {exc}"
    return True, None


@dataclass
class AdRuleHit:
    """Single rule match record explaining an ad decision."""

    rule_id: str
    category: str
    score: int
    evidence: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize rule hit for API responses and job_items."""
        return {
            "rule_id": self.rule_id,
            "category": self.category,
            "score": self.score,
            "evidence": self.evidence[:120],
        }


@dataclass
class AdDecision:
    """Result of running the ad filter on a message or sample."""

    matched: bool
    action: str = "allow"  # allow | skip | strip
    score: int = 0
    threshold: Optional[int] = None
    whitelisted: bool = False
    reasons: list[AdRuleHit] = field(default_factory=list)

    @property
    def primary_rule(self) -> str:
        """Return primary rule identifier for compact skip_reason labels."""
        return self.reasons[0].rule_id if self.reasons else "advertisement"

    def to_dict(self) -> dict[str, Any]:
        """Serialize decision for API responses."""
        return {
            "matched": self.matched,
            "action": self.action,
            "score": self.score,
            "threshold": self.threshold,
            "whitelisted": self.whitelisted,
            "reasons": [hit.to_dict() for hit in self.reasons],
        }


@dataclass
class AdFilterPolicy:  # pylint: disable=too-many-instance-attributes
    """Configurable layered ad-filtering policy."""

    mode: str = DEFAULT_AD_MODE
    action: str = DEFAULT_AD_ACTION
    enabled_packs: list[str] = field(
        default_factory=lambda: list(DEFAULT_ENABLED_PACKS)
    )
    blacklist_keywords: list[str] = field(default_factory=list)
    blacklist_regex: list[str] = field(default_factory=list)
    blocked_sender_ids: list[str] = field(default_factory=list)
    whitelist_keywords: list[str] = field(default_factory=list)
    whitelist_domains: list[str] = field(default_factory=list)
    whitelist_sender_ids: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, raw: Optional[dict[str, Any]]) -> "AdFilterPolicy":
        """Build a normalized AdFilterPolicy from dict."""
        if not isinstance(raw, dict):
            return cls()
        mode = str(raw.get("mode", DEFAULT_AD_MODE)).strip().lower()
        if mode not in AD_MODES:
            mode = DEFAULT_AD_MODE
        action = str(raw.get("action", DEFAULT_AD_ACTION)).strip().lower()
        if action not in AD_ACTIONS:
            action = DEFAULT_AD_ACTION
        raw_packs = raw.get("enabled_packs")
        if raw_packs is None:
            packs = list(DEFAULT_ENABLED_PACKS)
        else:
            packs = [
                str(p).strip() for p in raw_packs if str(p).strip() in AD_RULE_PACKS
            ]
        return cls(
            mode=mode,
            action=action,
            enabled_packs=list(dict.fromkeys(packs)),
            blacklist_keywords=_clean_str_list(raw.get("blacklist_keywords")),
            blacklist_regex=_clean_str_list(raw.get("blacklist_regex"), limit=100),
            blocked_sender_ids=_clean_str_list(raw.get("blocked_sender_ids")),
            whitelist_keywords=_clean_str_list(raw.get("whitelist_keywords")),
            whitelist_domains=[
                d.lower() for d in _clean_str_list(raw.get("whitelist_domains"))
            ],
            whitelist_sender_ids=_clean_str_list(raw.get("whitelist_sender_ids")),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize policy to JSON/YAML dict."""
        return {
            "mode": self.mode,
            "action": self.action,
            "enabled_packs": list(self.enabled_packs),
            "blacklist_keywords": list(self.blacklist_keywords),
            "blacklist_regex": list(self.blacklist_regex),
            "blocked_sender_ids": list(self.blocked_sender_ids),
            "whitelist_keywords": list(self.whitelist_keywords),
            "whitelist_domains": list(self.whitelist_domains),
            "whitelist_sender_ids": list(self.whitelist_sender_ids),
        }

    def merge_legacy_keywords(
        self, keywords: Optional[Iterable[Any]]
    ) -> "AdFilterPolicy":
        """Return a copy combining legacy filter_advertisement_list entries."""
        merged = list(self.blacklist_keywords)
        seen = set(merged)
        for item in keywords or ():
            text = str(item).strip()
            if text and text not in seen:
                seen.add(text)
                merged.append(text)
        return AdFilterPolicy(
            mode=self.mode,
            action=self.action,
            enabled_packs=list(self.enabled_packs),
            blacklist_keywords=merged,
            blacklist_regex=list(self.blacklist_regex),
            blocked_sender_ids=list(self.blocked_sender_ids),
            whitelist_keywords=list(self.whitelist_keywords),
            whitelist_domains=list(self.whitelist_domains),
            whitelist_sender_ids=list(self.whitelist_sender_ids),
        )


def validate_ad_filter_policy(raw: Any) -> tuple[dict[str, Any], dict[str, str]]:
    """Validate an ad filter policy dict and reject invalid/unsafe regexes."""
    if raw is None:
        return AdFilterPolicy().to_dict(), {}
    if not isinstance(raw, dict):
        return {}, {"ad_filter": "must be an object"}
    errors: dict[str, str] = {}
    mode = raw.get("mode")
    if mode is not None and str(mode).strip().lower() not in AD_MODES:
        errors["ad_filter.mode"] = "must be off, lenient, balanced, or strict"
    action = raw.get("action")
    if action is not None and str(action).strip().lower() not in AD_ACTIONS:
        errors["ad_filter.action"] = "must be skip or strip"
    packs = raw.get("enabled_packs")
    if packs is not None:
        if not isinstance(packs, list):
            errors["ad_filter.enabled_packs"] = "must be a list"
        else:
            bad = [str(p) for p in packs if str(p).strip() not in AD_RULE_PACKS]
            if bad:
                errors["ad_filter.enabled_packs"] = f"unknown pack(s): {', '.join(bad)}"
    regexes = raw.get("blacklist_regex")
    if regexes is not None:
        if not isinstance(regexes, list):
            errors["ad_filter.blacklist_regex"] = "must be a list"
        else:
            for idx, pattern in enumerate(regexes):
                ok, err = validate_safe_regex(str(pattern).strip())
                if not ok:
                    errors[f"ad_filter.blacklist_regex[{idx}]"] = str(err)
                    break
    for list_field in (
        "blacklist_keywords",
        "blocked_sender_ids",
        "whitelist_keywords",
        "whitelist_domains",
        "whitelist_sender_ids",
    ):
        val = raw.get(list_field)
        if val is not None and not isinstance(val, list):
            errors[f"ad_filter.{list_field}"] = "must be a list"
    if errors:
        return {}, errors
    return AdFilterPolicy.from_dict(raw).to_dict(), errors


def _extract_sender_ids(message: Any) -> set[str]:
    """Collect string IDs from sender, chat, and forward origin objects."""
    ids: set[str] = set()
    for attr in ("from_user", "sender_chat", "forward_from", "forward_from_chat"):
        obj = getattr(message, attr, None)
        obj_id = getattr(obj, "id", None)
        if obj_id is not None:
            ids.add(str(obj_id))
    return ids


def _extract_buttons(message: Any) -> list[tuple[str, str]]:
    """Extract (label, url) pairs from inline keyboard buttons."""
    markup = getattr(message, "reply_markup", None)
    keyboard = getattr(markup, "inline_keyboard", None)
    if not keyboard:
        return []
    buttons: list[tuple[str, str]] = []
    for row in keyboard:
        for btn in row or ():
            text = str(getattr(btn, "text", "") or "").strip()
            url = str(getattr(btn, "url", "") or "").strip()
            if text or url:
                buttons.append((text, url))
    return buttons


def _extract_urls(text: str, message: Any = None) -> list[str]:
    """Extract HTTP(S) URLs from message text and hyperlink entities."""
    urls = [raw.rstrip(").,;!?>]") for raw in re.findall(r"https?://[^\s<>\"']+", text)]
    if message is not None:
        for attr in ("entities", "caption_entities"):
            for entity in getattr(message, attr, None) or ():
                url = getattr(entity, "url", None)
                if url:
                    urls.append(str(url).strip())
    return urls


def _normalize_domain(raw_domain: str) -> str:
    """Normalize a whitelist domain entry, stripping optional scheme and path."""
    text = str(raw_domain or "").strip().lower()
    if not text:
        return ""
    if "://" in text:
        try:
            return (urlparse(text).hostname or "").lower()
        except ValueError:
            return ""
    return text.split("/", 1)[0].split("?", 1)[0].split(":", 1)[0].strip(".")


def _domain_matches(url: str, domains: list[str]) -> bool:
    """Return True when the URL host matches or is a subdomain of domains."""
    if not domains:
        return False
    try:
        host = (urlparse(url).hostname or "").lower()
    except ValueError:
        return False
    if not host:
        return False
    normalized = [d for d in (_normalize_domain(raw) for raw in domains) if d]
    return any(host == dom or host.endswith(f".{dom}") for dom in normalized)


def _check_whitelist(
    text: str,
    sender_ids: set[str],
    urls: list[str],
    policy: AdFilterPolicy,
) -> bool:
    """Return True when sender, keyword, or domain matches the whitelist."""
    if policy.whitelist_sender_ids and (sender_ids & set(policy.whitelist_sender_ids)):
        return True
    lowered = text.lower()
    if any(kw.lower() in lowered for kw in policy.whitelist_keywords):
        return True
    if policy.whitelist_domains and any(
        _domain_matches(url, policy.whitelist_domains) for url in urls
    ):
        return True
    return False


def _score_buttons(buttons: list[tuple[str, str]]) -> list[AdRuleHit]:
    """Score inline keyboard buttons matching promo URLs or CTA text."""
    hits: list[AdRuleHit] = []
    for btn_text, btn_url in buttons:
        if btn_url and _BUTTON_URL_RE.search(btn_url):
            hits.append(
                AdRuleHit(
                    rule_id="inline_button_url",
                    category="inline_promo_buttons",
                    score=3,
                    evidence=f"{btn_text} -> {btn_url}",
                )
            )
            continue
        if btn_text and _BUTTON_TEXT_RE.search(btn_text) and btn_url:
            hits.append(
                AdRuleHit(
                    rule_id="inline_button_cta",
                    category="inline_promo_buttons",
                    score=2,
                    evidence=f"{btn_text} -> {btn_url}",
                )
            )
    return hits


def _evaluate_hard_rules(
    clean_text: str, senders: set[str], policy: AdFilterPolicy
) -> list[AdRuleHit]:
    """Evaluate explicit sender, keyword, and regex blacklist rules."""
    hits: list[AdRuleHit] = []
    blocked_match = senders & set(policy.blocked_sender_ids)
    if blocked_match:
        hits.append(
            AdRuleHit(
                rule_id="blocked_sender",
                category="hard_blacklist",
                score=_HARD_SCORE,
                evidence=",".join(sorted(blocked_match)),
            )
        )
    lowered_text = clean_text.lower()
    for keyword in policy.blacklist_keywords:
        if keyword and keyword.lower() in lowered_text:
            hits.append(
                AdRuleHit(
                    rule_id="blacklist_keyword",
                    category="hard_blacklist",
                    score=_HARD_SCORE,
                    evidence=keyword,
                )
            )
            break
    for pattern in policy.blacklist_regex:
        ok, _ = validate_safe_regex(pattern)
        if not ok:
            continue
        match = re.search(pattern, clean_text, re.IGNORECASE)
        if match:
            hits.append(
                AdRuleHit(
                    rule_id="blacklist_regex",
                    category="hard_blacklist",
                    score=_HARD_SCORE,
                    evidence=match.group(0),
                )
            )
            break
    return hits


def _evaluate_pack_rules(
    clean_text: str, btn_list: list[tuple[str, str]], policy: AdFilterPolicy
) -> list[AdRuleHit]:
    """Evaluate enabled heuristic ad rule packs and inline button rules."""
    hits: list[AdRuleHit] = []
    for pack_id in policy.enabled_packs:
        if pack_id == "inline_promo_buttons":
            hits.extend(_score_buttons(btn_list))
            continue
        pack = AD_RULE_PACKS.get(pack_id)
        if not pack:
            continue
        for rule_id, score, compiled, _ in pack["rules"]:
            match = compiled.search(clean_text)
            if match:
                hits.append(
                    AdRuleHit(
                        rule_id=rule_id,
                        category=pack_id,
                        score=score,
                        evidence=match.group(0),
                    )
                )
    return hits


def evaluate_content(
    *,
    text: str,
    policy: AdFilterPolicy,
    sender_ids: Optional[set[str]] = None,
    buttons: Optional[list[tuple[str, str]]] = None,
    urls: Optional[list[str]] = None,
) -> AdDecision:
    """Evaluate raw text/sender/buttons against an AdFilterPolicy."""
    clean_text = (text or "")[:MAX_TEXT_SCAN_LENGTH]
    senders = sender_ids or set()
    btn_list = buttons or []
    url_list = urls if urls is not None else _extract_urls(clean_text)
    threshold = AD_MODES.get(policy.mode, AD_MODES[DEFAULT_AD_MODE])

    # Whitelist always wins before hard or heuristic rules.
    if _check_whitelist(clean_text, senders, url_list, policy):
        return AdDecision(
            matched=False,
            action="allow",
            score=0,
            threshold=threshold,
            whitelisted=True,
        )

    extra_urls = [u for u in url_list if u and u not in clean_text]
    scan_text = f"{clean_text}\n" + "\n".join(extra_urls) if extra_urls else clean_text
    hits = _evaluate_hard_rules(scan_text, senders, policy)
    if threshold is not None and (scan_text.strip() or btn_list):
        hits.extend(_evaluate_pack_rules(scan_text, btn_list, policy))

    total_score = sum(hit.score for hit in hits)
    hard_matched = any(hit.score >= _HARD_SCORE for hit in hits)
    matched = hard_matched or (threshold is not None and total_score >= threshold)
    return AdDecision(
        matched=matched,
        action=policy.action if matched else "allow",
        score=total_score,
        threshold=threshold,
        whitelisted=False,
        reasons=hits,
    )


def evaluate_message_ad(
    message: Any,
    policy: AdFilterPolicy,
    *,
    caption_override: Optional[str] = None,
) -> AdDecision:
    """Evaluate a Pyrogram Message using RAW caption/text/entities/buttons."""
    raw_caption = (
        caption_override
        if caption_override is not None
        else (getattr(message, "caption", None) or "")
    )
    raw_text = getattr(message, "text", None) or ""
    combined = "\n".join(part for part in (raw_caption, raw_text) if part)
    sender_ids = _extract_sender_ids(message)
    buttons = _extract_buttons(message)
    urls = _extract_urls(combined, message)
    return evaluate_content(
        text=combined,
        policy=policy,
        sender_ids=sender_ids,
        buttons=buttons,
        urls=urls,
    )


def evaluate_sample_ad(sample: dict[str, Any], policy: AdFilterPolicy) -> AdDecision:
    """Evaluate a test payload dict from ``POST /api/v1/filters/test``."""
    text = str(sample.get("text") or sample.get("caption") or "")
    raw_sender = sample.get("sender_id")
    sender_ids = {str(raw_sender)} if raw_sender not in (None, "") else set()
    buttons: list[tuple[str, str]] = []
    for btn in sample.get("buttons") or ():
        if isinstance(btn, dict):
            buttons.append((str(btn.get("text") or ""), str(btn.get("url") or "")))
    return evaluate_content(
        text=text,
        policy=policy,
        sender_ids=sender_ids,
        buttons=buttons,
    )


def strip_ad_lines(
    text: str,
    policy: AdFilterPolicy,
    replace_list: Optional[Iterable[Any]] = None,
    *,
    sender_ids: Optional[set[str]] = None,
    urls: Optional[list[str]] = None,
    message: Any = None,
) -> str:
    """Remove explicit replacement strings and lines triggering ad rules."""
    if not text:
        return text
    cleaned = text
    for item in replace_list or ():
        token = str(item)
        if token:
            cleaned = cleaned.replace(token, "")

    eff_senders = (
        sender_ids
        if sender_ids is not None
        else (_extract_sender_ids(message) if message is not None else None)
    )
    eff_urls = (
        urls
        if urls is not None
        else (_extract_urls(cleaned, message) if message is not None else None)
    )
    whole = evaluate_content(
        text=cleaned, policy=policy, sender_ids=eff_senders, urls=eff_urls
    )
    if whole.whitelisted or not whole.matched:
        return cleaned.strip()

    lines = cleaned.splitlines()
    evaluated = [(line, evaluate_content(text=line, policy=policy)) for line in lines]
    # First pass: drop only lines that individually match the policy (preserving
    # benign lines with incidental sub-threshold cues).
    kept_first = [line for line, dec in evaluated if dec.whitelisted or not dec.matched]
    first_result = "\n".join(kept_first).strip()
    if len(kept_first) < len(lines):
        recheck = evaluate_content(
            text=first_result, policy=policy, sender_ids=eff_senders
        )
        if recheck.whitelisted or not recheck.matched:
            return first_result

    # Second pass: when multiple sub-threshold lines combined to trip the whole
    # caption, strip the contributing lines while keeping whitelisted/clean ones.
    kept_lines = [
        line
        for line, dec in evaluated
        if dec.whitelisted or (not dec.reasons and not dec.matched)
    ]
    return "\n".join(kept_lines).strip()


class AlbumDecisionCache:
    """Bounded thread-safe cache propagating ad decisions across album items."""

    def __init__(self, max_per_chat: int = 500, max_chats: int = 256):
        self._max_per_chat = max(1, int(max_per_chat))
        self._max_chats = max(1, int(max_chats))
        self._lock = threading.RLock()
        self._cache: OrderedDict[str, OrderedDict[str, AdDecision]] = OrderedDict()

    def get(self, chat_id: Any, media_group_id: Any) -> Optional[AdDecision]:
        """Return cached AdDecision for a media group, if recorded."""
        if not media_group_id:
            return None
        with self._lock:
            chat_key = str(chat_id)
            group_map = self._cache.get(chat_key)
            if not group_map:
                return None
            self._cache.move_to_end(chat_key)
            return group_map.get(str(media_group_id))

    def set(self, chat_id: Any, media_group_id: Any, decision: AdDecision) -> None:
        """Store an AdDecision for a media group."""
        if not media_group_id:
            return
        with self._lock:
            chat_key = str(chat_id)
            group_map = self._cache.get(chat_key)
            if group_map is None:
                group_map = OrderedDict()
                self._cache[chat_key] = group_map
            else:
                self._cache.move_to_end(chat_key)
            while len(self._cache) > self._max_chats:
                self._cache.popitem(last=False)
            group_key = str(media_group_id)
            group_map[group_key] = decision
            group_map.move_to_end(group_key)
            while len(group_map) > self._max_per_chat:
                group_map.popitem(last=False)

    def clear_chat(self, chat_id: Any) -> None:
        """Evict all cached album ad decisions for ``chat_id``."""
        with self._lock:
            self._cache.pop(str(chat_id), None)


def list_rule_packs() -> list[dict[str, Any]]:
    """Return metadata for built-in ad rule packs for UI/API discovery."""
    return [
        {
            "id": pack_id,
            "label_key": meta["label_key"],
            "default_enabled": bool(meta["default_enabled"]),
            "rule_count": len(meta["rules"]) or 1,
        }
        for pack_id, meta in AD_RULE_PACKS.items()
    ]

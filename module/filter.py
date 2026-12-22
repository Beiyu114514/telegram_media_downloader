"""Filter for download"""

import re
import threading
from datetime import datetime
from typing import Any, Optional, Tuple

from ply import lex, yacc

from module.ad_filter import MAX_TEXT_SCAN_LENGTH, validate_safe_regex
from utils.format import get_byte_from_str
from utils.meta_data import MetaData, NoneObj, ReString

_MAX_FILTER_EXPR_LENGTH = 4096
_MAX_NUMERIC_MAGNITUDE = 10**18


def _is_numeric(value: Any) -> bool:
    """Return True for strict numeric values (int/float, excluding bool)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _check_numeric_bounds(value: Any) -> Any:
    """Reject extreme numeric magnitudes that could cause bignum CPU/memory DoS."""
    if _is_numeric(value) and abs(value) > _MAX_NUMERIC_MAGNITUDE:
        raise ValueError("Numeric value exceeds allowed range")
    return value


# pylint: disable = R0904
class BaseFilter:
    """for normal filter"""

    def __init__(self, debug: bool = False):
        """
         Parameters
        ----------
        debug: bool
            If output debug info

        """
        self.names: dict = {}
        self.debug = debug
        self._exec_lock = threading.RLock()
        self.lexer = lex.lex(module=self)
        self.yacc = yacc.yacc(module=self)

    def reset(self):
        """Reset all symbol"""
        self.names.clear()

    def exec(self, filter_str: str) -> Any:
        """Exec filter str safely under lock."""
        if not isinstance(filter_str, str):
            raise ValueError("Filter expression must be a string")
        if len(filter_str) > _MAX_FILTER_EXPR_LENGTH:
            raise ValueError(
                f"Filter expression exceeds {_MAX_FILTER_EXPR_LENGTH} characters"
            )
        with self._exec_lock:
            return self.yacc.parse(filter_str, lexer=self.lexer, debug=self.debug)

    def _output(self, output_str: str):
        """For print debug info"""
        if self.debug:
            print(output_str)

    reserved = {
        "and": "AND",
        "or": "OR",
    }

    tokens = (
        "NAME",
        "NUMBER",
        "GE",
        "LE",
        "LOR",
        "LAND",
        "STRING",
        "RESTRING",
        "BYTE",
        "EQ",
        "NE",
        "TIME",
        "AND",
        "OR",
    )

    literals = ["=", "+", "-", "*", "/", "(", ")", ">", "<"]

    # t_NAME = r'[a-zA-Z_][a-zA-Z0-9_]*'
    t_GE = r">="
    t_LE = r"<="
    t_LOR = r"\|\|"
    t_LAND = r"&&"
    t_EQ = r"=="
    t_NE = r"!="

    def t_BYTE(self, t):
        r"\d{1,}(B|KB|MB|GB|TB)"
        if len(t.value) > 24:
            raise ValueError("Byte literal exceeds allowed range")
        t.value = _check_numeric_bounds(get_byte_from_str(t.value))
        t.type = "NUMBER"
        return t

    def t_TIME(self, t):
        r"\d{4}-\d{1,2}-\d{1,2}[ ]{1,}\d{1,2}:\d{1,2}:\d{1,2}"
        t.value = datetime.strptime(t.value, "%Y-%m-%d %H:%M:%S")
        return t

    def t_STRING(self, t):
        r"'.*?'"
        # r"'([^\\']+|\\'|\\\\)*'"
        t.value = t.value[1:-1]
        return t

    def t_RESTRING(self, t):
        r"r'.*?'"
        # r"r'([^\\']+|\\'|\\\\)*'"
        t.value = t.value[2:-1]
        return t

    def t_NAME(self, t):
        r"[a-zA-Z_][a-zA-Z0-9_]*"
        t.type = BaseFilter.reserved.get(t.value, "NAME")
        return t

    def t_NUMBER(self, t):
        r"\d+"
        if len(t.value) > 19:
            raise ValueError("Numeric literal exceeds allowed range")
        t.value = _check_numeric_bounds(int(t.value))
        return t

    t_ignore = " \t"

    def t_newline(self, t):
        r"\n+"
        t.lexer.lineno += t.value.count("\n")

    def t_error(self, t):
        """Raise ValueError on illegal characters instead of skipping."""
        raise ValueError(f"Illegal character '{t.value[0]}'")

    precedence = (
        ("left", "LOR", "OR"),
        ("left", "LAND", "AND"),
        ("left", "EQ", "NE"),
        ("nonassoc", ">", "<", "GE", "LE"),
        ("left", "+", "-"),
        ("left", "*", "/"),
        ("right", "UMINUS"),
    )

    def p_statement_assign(self, p):
        'statement : NAME "=" expression'
        try:
            p[1] = self.names[p[1]]
        except KeyError as e:
            raise ValueError(f"Undefined name {p[1]}") from e
        self.p_expression_eq(p)

    def p_statement_expr(self, p):
        "statement : expression"
        self._output(p[1])
        p[0] = p[1]

    def p_expression_binop(self, p):
        """expression : expression '+' expression
        | expression '-' expression
        | expression '*' expression
        | expression '/' expression"""
        self.check_type(p)
        if isinstance(p[1], NoneObj):
            p[1] = 0
        if isinstance(p[3], NoneObj):
            p[3] = 0

        if p[2] == "+":
            if not (
                (_is_numeric(p[1]) and _is_numeric(p[3]))
                or (isinstance(p[1], str) and isinstance(p[3], str))
            ):
                raise ValueError(f"Unsupported '+' operands: {p[1]!r} and {p[3]!r}")
            p[0] = _check_numeric_bounds(p[1] + p[3])
        elif p[2] == "-":
            if not (_is_numeric(p[1]) and _is_numeric(p[3])):
                raise ValueError(f"Unsupported '-' operands: {p[1]!r} and {p[3]!r}")
            p[0] = _check_numeric_bounds(p[1] - p[3])
        elif p[2] == "*":
            if not (_is_numeric(p[1]) and _is_numeric(p[3])):
                raise ValueError(f"Unsupported '*' operands: {p[1]!r} and {p[3]!r}")
            lhs = abs(p[1])
            rhs = abs(p[3])
            if lhs > 0 and rhs > _MAX_NUMERIC_MAGNITUDE / max(lhs, 1):
                raise ValueError("Numeric multiplication exceeds allowed range")
            p[0] = _check_numeric_bounds(p[1] * p[3])
        elif p[2] == "/":
            if not (_is_numeric(p[1]) and _is_numeric(p[3])):
                raise ValueError(f"Unsupported '/' operands: {p[1]!r} and {p[3]!r}")
            if p[3] == 0:
                raise ValueError("Division by zero")
            p[0] = _check_numeric_bounds(p[1] / p[3])

        self._output(f"binop {p[1]} {p[2]} {p[3]} = {p[0]}")

    def p_expression_comp(self, p):
        """expression : expression '>' expression
        | expression '<' expression"""
        self.check_type(p)
        if isinstance(p[1], NoneObj) or isinstance(p[3], NoneObj):
            p[0] = False
            return

        if p[1] is None or p[3] is None:
            p[0] = False
            return
        if p[2] == ">":
            p[0] = p[1] > p[3]
        elif p[2] == "<":
            p[0] = p[1] < p[3]

    def p_expression_uminus(self, p):
        "expression : '-' expression %prec UMINUS"
        if not _is_numeric(p[2]):
            raise ValueError(f"Unary '-' requires numeric operand, got {p[2]!r}")
        p[0] = _check_numeric_bounds(-p[2])

    def p_expression_ge(self, p):
        "expression : expression GE expression"
        self.check_type(p)
        if isinstance(p[1], NoneObj) or isinstance(p[3], NoneObj):
            p[0] = False
            return

        if p[1] is None or p[3] is None:
            p[0] = False
            return

        p[0] = p[1] >= p[3]
        self._output(f"{p[1]} {p[2]} {p[3]} {p[0]}")

    def p_expression_le(self, p):
        "expression : expression LE expression"
        self.check_type(p)
        if isinstance(p[1], NoneObj) or isinstance(p[3], NoneObj):
            p[0] = False
            return

        if p[1] is None or p[3] is None:
            p[0] = False
            return

        p[0] = p[1] <= p[3]
        self._output(f"{p[1]} {p[2]} {p[3]} = {p[0]}")

    def p_expression_eq(self, p):
        "expression : expression EQ expression"
        self.check_type(p)
        if isinstance(p[1], NoneObj) or isinstance(p[3], NoneObj):
            p[0] = False
            return

        if p[1] is None or p[3] is None:
            p[0] = False
            return

        if isinstance(p[3], ReString):
            if not isinstance(p[1], str):
                p[0] = False
                return
            try:
                p[0] = (
                    re.fullmatch(
                        p[3].re_string,
                        p[1][:MAX_TEXT_SCAN_LENGTH],
                        re.MULTILINE,
                    )
                    is not None
                )
            except re.error as exc:
                raise ValueError(f"Invalid regex '{p[3].re_string}': {exc}") from exc
            self._output(f"{p[1]} {p[2]} {p[3].re_string} {p[0]}")
        elif isinstance(p[1], ReString):
            if not isinstance(p[3], str):
                p[0] = False
                return
            try:
                p[0] = (
                    re.fullmatch(
                        p[1].re_string,
                        p[3][:MAX_TEXT_SCAN_LENGTH],
                        re.MULTILINE,
                    )
                    is not None
                )
            except re.error as exc:
                raise ValueError(f"Invalid regex '{p[1].re_string}': {exc}") from exc
            self._output(f"{p[1].re_string} {p[2]} {p[3]} {p[0]}")
        else:
            p[0] = p[1] == p[3]
            self._output(f"{p[1]} {p[2]} {p[3]} {p[0]}")

    def p_expression_ne(self, p):
        "expression : expression NE expression"
        self.check_type(p)
        if isinstance(p[1], NoneObj) or isinstance(p[3], NoneObj):
            p[0] = False
            return

        if p[1] is None or p[3] is None:
            p[0] = False
            return
        if isinstance(p[3], ReString):
            if not isinstance(p[1], str):
                p[0] = False
                return
            try:
                p[0] = (
                    re.fullmatch(
                        p[3].re_string,
                        p[1][:MAX_TEXT_SCAN_LENGTH],
                        re.MULTILINE,
                    )
                    is None
                )
            except re.error as exc:
                raise ValueError(f"Invalid regex '{p[3].re_string}': {exc}") from exc
            self._output(f"{p[1]} {p[2]} {p[3].re_string} {p[0]}")
        elif isinstance(p[1], ReString):
            if not isinstance(p[3], str):
                p[0] = False
                return
            try:
                p[0] = (
                    re.fullmatch(
                        p[1].re_string,
                        p[3][:MAX_TEXT_SCAN_LENGTH],
                        re.MULTILINE,
                    )
                    is None
                )
            except re.error as exc:
                raise ValueError(f"Invalid regex '{p[1].re_string}': {exc}") from exc
            self._output(f"{p[1].re_string} {p[2]} {p[3]} {p[0]}")
        else:
            p[0] = p[1] != p[3]
            self._output(f"{p[1]} {p[2]} {p[3]} = {p[0]}")

    def p_expression_group(self, p):
        "expression : '(' expression ')'"
        p[0] = p[2]

    def p_expression_number(self, p):
        "expression : NUMBER"
        p[0] = p[1]

    def p_expression_time(self, p):
        "expression : TIME"
        p[0] = p[1]

    def p_expression_name(self, p):
        "expression : NAME"
        try:
            p[0] = self.names[p[1]]
        except Exception as e:
            self._output(f"Undefined name '{p[1]}'")
            raise ValueError(f"Undefined name {p[1]}") from e
            # FIXME: not support not exist name
            # p[0] = NoneObj()

    def p_expression_lor(self, p):
        "expression : expression LOR expression"
        p[0] = p[1] or p[3]

    def p_expression_land(self, p):
        "expression : expression LAND expression"
        p[0] = p[1] and p[3]

    def p_expression_or(self, p):
        "expression : expression OR expression"
        p[0] = p[1] or p[3]

    def p_expression_and(self, p):
        "expression : expression AND expression"
        p[0] = p[1] and p[3]

    def p_expression_string(self, p):
        "expression : STRING"
        p[0] = p[1]

    def p_expression_restring(self, p):
        "expression : RESTRING"
        ok, err = validate_safe_regex(p[1])
        if not ok:
            raise ValueError(f"Invalid or unsafe regex '{p[1]}': {err}")
        p[0] = ReString(p[1])
        self._output("RESTRING : " + p[0].re_string)

    # pylint: disable = C0116
    def p_error(self, p):
        if p:
            raise ValueError(f"Syntax error at '{p.value}'")

        raise ValueError("Syntax error at EOF")

    def check_type(self, p):
        """Check filter type if is right"""
        if (
            p[1] is None
            or isinstance(p[1], NoneObj)
            or p[3] is None
            or isinstance(p[3], NoneObj)
        ):
            return
        if isinstance(p[1], ReString) or isinstance(p[3], ReString):
            # Regex comparisons intentionally yield False for non-str operands
            # (e.g. ``num == r'a.c'``); the comparison handlers handle that.
            return
        if isinstance(p[1], bool):
            if not isinstance(p[3], bool):
                raise ValueError(f"{p[1]} is bool but {p[3]} is not")
        elif isinstance(p[1], str):
            if not isinstance(p[3], (str, ReString)):
                raise ValueError(f"{p[1]} is str but {p[3]} is not")
        elif isinstance(p[1], ReString):
            if not isinstance(p[3], str):
                raise ValueError(f"{p[1]} is regex but {p[3]} is not str")
        elif _is_numeric(p[1]):
            if not _is_numeric(p[3]):
                raise ValueError(f"{p[1]} is {type(p[1]).__name__} but {p[3]} is not")
        elif isinstance(p[1], datetime):
            if not isinstance(p[3], datetime):
                raise ValueError(f"{p[1]} is datetime but {p[3]} is not")
        elif isinstance(p[1], list):
            if not isinstance(p[3], list):
                raise ValueError(f"{p[1]} is list but {p[3]} is not")


class Filter:
    """filter for telegram download"""

    def __init__(self):
        self.filter = BaseFilter()

    def set_meta_data(self, meta_data: MetaData):
        """Set meta data for filter safely under execution lock."""
        with self.filter._exec_lock:  # pylint: disable=protected-access
            self.filter.reset()
            self.filter.names = meta_data.data()

    def set_debug(self, debug: bool):
        """Set Filter Debug Model"""
        self.filter.debug = debug

    def exec(self, filter_str: str) -> bool:
        """Exec filter str"""
        with self.filter._exec_lock:  # pylint: disable=protected-access
            if self.filter.names:
                res = self.filter.exec(filter_str)
                if isinstance(res, bool):
                    return res
                return False
            raise ValueError("meta data cannot be empty!")

    def eval_with_meta_data(self, meta_data: MetaData, filter_str: str) -> bool:
        """Atomically bind metadata and evaluate ``filter_str`` under one lock."""
        with self.filter._exec_lock:  # pylint: disable=protected-access
            self.filter.reset()
            self.filter.names = meta_data.data()
            if not self.filter.names:
                raise ValueError("meta data cannot be empty!")
            res = self.filter.exec(filter_str)
            return res if isinstance(res, bool) else False

    def check_filter(self, filter_str: str) -> Tuple[bool, Optional[str]]:
        """check filter str"""
        try:
            return not self.exec(filter_str) is None, None
        except Exception as e:
            return False, str(e)

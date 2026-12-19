"""Условие варианта и нормализация навыков (Python-сторона).

DuckDB-сторона (sql/skills.sql) реализует то же самое независимо, на SQL.
"""
import re
from itertools import combinations

ROLE = "Программист, разработчик"
# Go/Golang отдельным словом в названии: "Golang-разработчик", "Senior Go developer", "Go-разработчик".
# Слева и справа не должно быть буквы/цифры, поэтому "Google", "Django", "Gorilla" не попадают.
# Справа также запрещены '+' и '#'.
NAME_RE = re.compile(r"(^|[^a-zа-яё0-9])(go|golang)([^a-zа-яё0-9+#]|$)")
ALIASES = {"golang": "go"}
_ws = re.compile(r"\s+")


def is_variant(role: str, name: str) -> bool:
    return role == ROLE and NAME_RE.search(name.lower()) is not None


def norm_skills(key_skills: str) -> list[str]:
    """'Go; PostgreSQL; Golang ' -> ['go', 'postgresql'] (lower, trim, схлопнуть пробелы, алиасы, без дублей, sorted)."""
    out = set()
    for s in (key_skills or "").split(";"):
        s = _ws.sub(" ", s.strip().lower())
        if s:
            out.add(ALIASES.get(s, s))
    return sorted(out)


def combos(skills: list[str], k: int):
    """Все сочетания размера k (skills уже отсортированы, значит ключи канонические)."""
    return combinations(skills, k)


SEP = " | "

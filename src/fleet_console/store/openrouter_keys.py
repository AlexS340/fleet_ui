"""Личные токены вне SQLite, каталогов прогонов и экспортируемых настроек."""

from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile


class OpenRouterKeys:
    def __init__(self, home: Path) -> None:
        self.directory = home / "credentials" / "openrouter"

    def _path(self, owner: str) -> Path:
        if not owner:
            raise ValueError("Не определён владелец ключа")
        return self.directory / sha256(owner.encode()).hexdigest()

    def get(self, owner: str) -> str:
        try:
            return self._path(owner).read_text(encoding="ascii")
        except FileNotFoundError:
            return ""

    def save(self, owner: str, token: str) -> None:
        token = token.strip()
        if not token or any(ord(c) < 33 or ord(c) > 126 for c in token):
            raise ValueError("Введите ключ без пробелов и переводов строки")
        path = self._path(owner)
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=self.directory, delete=False) as tmp:
            temporary = Path(tmp.name)
            try:
                tmp.write(token.encode("ascii"))
                tmp.flush()
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)

    def remove(self, owner: str) -> None:
        self._path(owner).unlink(missing_ok=True)

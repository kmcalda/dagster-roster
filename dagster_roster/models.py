from dataclasses import dataclass

@dataclass
class User:
    id: int
    username: str
    hashed_password: str
    is_admin: bool = False


from collections.abc import Iterator
from os import environ

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, Session

DATABASE_URL = environ.get(
    "DATABASE_URL",
    "postgresql+psycopg://demo:demo_password@127.0.0.1:5442/pessimistic_demo",
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=20, max_overflow=20)


class Base(DeclarativeBase):
    pass


def get_db() -> Iterator[Session]:
    with Session(engine) as session:
        yield session

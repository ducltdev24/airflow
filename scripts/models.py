from __future__ import annotations

from sqlalchemy import Column, Date, DateTime, Float, Integer, String, Text
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class Vocabulary(Base):
    __tablename__ = "vocabulary"

    id = Column(Integer, primary_key=True, autoincrement=True)
    word = Column(String(100), unique=True, index=True, nullable=False)
    phonetic = Column(String(120), nullable=False, default="")
    definition = Column(Text, nullable=False)
    example = Column(Text, nullable=False)
    example_2 = Column(Text, nullable=False, default="")
    example_3 = Column(Text, nullable=False, default="")
    image_url = Column(Text, nullable=False, default="")
    synonym = Column(String(120), nullable=False, default="")
    topic = Column(String(50), index=True, nullable=False, default="General")
    difficulty = Column(String(20), index=True, nullable=False, default="Beginner")
    mastery_level = Column(Float, nullable=False, default=0.0)
    status = Column(String(20), index=True, nullable=False, default="new")
    last_sent_at = Column(DateTime(timezone=True), nullable=True)
    next_review_at = Column(DateTime(timezone=True), nullable=True)
    interval_days = Column(Integer, nullable=False, default=0)
    repetition_count = Column(Integer, nullable=False, default=0)
    easiness_factor = Column(Float, nullable=False, default=2.5)
    priority = Column(Integer, nullable=False, default=1)


class UserProgress(Base):
    __tablename__ = "user_progress"

    id = Column(Integer, primary_key=True, autoincrement=True)
    username = Column(String(50), unique=True, nullable=False, default="default")
    exp = Column(Integer, nullable=False, default=0)
    level = Column(Integer, nullable=False, default=1)
    streak_days = Column(Integer, nullable=False, default=0)
    last_active_date = Column(Date, nullable=True)
    daily_goal = Column(Integer, nullable=False, default=10)
    daily_learned = Column(Integer, nullable=False, default=0)
    daily_goal_date = Column(Date, nullable=True)

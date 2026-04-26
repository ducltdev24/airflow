import logging
import os
import random
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Optional

import requests
from sqlalchemy import create_engine, func, inspect, text
from sqlalchemy.orm import Session, sessionmaker

from scripts.models import Base, UserProgress, Vocabulary

try:
    from airflow.models import Variable
except Exception:  # pragma: no cover
    Variable = None

class SpacedRepetitionEngine:
    """Simple spaced repetition scheduler with fixed intervals."""

    REVIEW_INTERVALS = [1, 3, 7, 30]

    def schedule_next(self, repetition_count: int) -> int:
        index = min(max(repetition_count, 0), len(self.REVIEW_INTERVALS) - 1)
        return self.REVIEW_INTERVALS[index]


class GamificationEngine:
    """Progress tracker for exp, level, streak and daily goals."""

    EXP_PER_WORD = 10
    EXP_PER_LEVEL = 100

    def apply_learning_event(self, progress: UserProgress, learned_words: int) -> Dict[str, int | bool]:
        today = date.today()
        level_before = progress.level

        if progress.daily_goal_date != today:
            progress.daily_goal_date = today
            progress.daily_learned = 0

        if progress.last_active_date is None:
            progress.streak_days = 1
        else:
            delta = (today - progress.last_active_date).days
            if delta == 1:
                progress.streak_days += 1
            elif delta > 1:
                progress.streak_days = 1

        progress.last_active_date = today
        progress.daily_learned += learned_words
        progress.exp += learned_words * self.EXP_PER_WORD
        progress.level = max(1, progress.exp // self.EXP_PER_LEVEL + 1)

        return {
            "level_up": progress.level > level_before,
            "level": progress.level,
            "exp": progress.exp,
            "streak_days": progress.streak_days,
            "daily_learned": progress.daily_learned,
            "daily_goal": progress.daily_goal,
        }


class EnglishLearningService:
    """Service layer for vocabulary storage, retrieval, and delivery."""

    DEFAULT_TOPICS: List[str] = [
        "Business",
        "Technology",
        "Daily Life",
        "Academic",
        "Travel",
        "Health",
    ]

    def __init__(self) -> None:
        """Initialize configuration, Telegram credentials, and database session."""
        self.logger = logging.getLogger(self.__class__.__name__)
        self.telegram_bot_token = self._get_config("TELEGRAM_BOT_TOKEN")
        self.telegram_chat_id = self._get_config("TELEGRAM_CHAT_ID")
        self.telegram_api_url = f"https://api.telegram.org/bot{self.telegram_bot_token}/sendMessage"
        self.db_url = self._get_config("VOCAB_DB_URL", "sqlite:////opt/airflow/data/english_learning.db")
        self.topic_filter = self._get_config("VOCAB_TOPIC_FILTER", "")
        self.ai_provider = self._get_config("AI_PROVIDER", "none").lower()
        self.ai_api_key = self._get_config("AI_API_KEY", "")
        self.ai_model = self._get_config("AI_MODEL", "gpt-4o-mini")
        self.ai_base_url = self._get_config("AI_BASE_URL", "https://api.openai.com/v1/chat/completions")
        self.engine = create_engine(self.db_url, future=True)
        self.session_factory = sessionmaker(bind=self.engine, autoflush=False, autocommit=False)
        self.spaced_engine = SpacedRepetitionEngine()
        self.gamification_engine = GamificationEngine()
        Base.metadata.create_all(self.engine)
        self._ensure_schema()
        self._ensure_default_progress()

    def _get_config(self, key: str, default: Optional[str] = None) -> str:
        """Read sensitive config from Airflow Variable first, then environment variables."""
        if Variable is not None:
            try:
                value = Variable.get(key, default_var=None)
                if value:
                    return value
            except Exception:
                self.logger.debug("Airflow Variable %s not available, fallback to env.", key)

        env_value = os.getenv(key, default)
        if env_value is not None and str(env_value).strip() == "":
            env_value = default
        if env_value is None:
            raise ValueError(f"Missing required configuration: {key}")
        return env_value

    def _ensure_schema(self) -> None:
        """Add new columns for older databases without migration tooling."""
        inspector = inspect(self.engine)
        if "vocabulary" not in inspector.get_table_names():
            return

        current_columns = {col["name"] for col in inspector.get_columns("vocabulary")}
        alter_statements = {
            "difficulty": "ALTER TABLE vocabulary ADD COLUMN difficulty VARCHAR(20) DEFAULT 'Beginner'",
            "example_2": "ALTER TABLE vocabulary ADD COLUMN example_2 TEXT DEFAULT ''",
            "example_3": "ALTER TABLE vocabulary ADD COLUMN example_3 TEXT DEFAULT ''",
            "image_url": "ALTER TABLE vocabulary ADD COLUMN image_url TEXT DEFAULT ''",
            "synonym": "ALTER TABLE vocabulary ADD COLUMN synonym VARCHAR(120) DEFAULT ''",
            "mastery_level": "ALTER TABLE vocabulary ADD COLUMN mastery_level FLOAT DEFAULT 0.0",
            "next_review_at": "ALTER TABLE vocabulary ADD COLUMN next_review_at DATETIME",
            "interval_days": "ALTER TABLE vocabulary ADD COLUMN interval_days INTEGER DEFAULT 0",
            "repetition_count": "ALTER TABLE vocabulary ADD COLUMN repetition_count INTEGER DEFAULT 0",
            "easiness_factor": "ALTER TABLE vocabulary ADD COLUMN easiness_factor FLOAT DEFAULT 2.5",
        }
        with self.engine.begin() as conn:
            for column, statement in alter_statements.items():
                if column not in current_columns:
                    conn.execute(text(statement))
            conn.execute(text("UPDATE vocabulary SET image_url = '' WHERE image_url IS NULL"))
            conn.execute(
                text(
                    "UPDATE vocabulary "
                    "SET image_url = '' "
                    "WHERE image_url LIKE 'https://source.unsplash.com/%'"
                )
            )

    def _ensure_default_progress(self) -> None:
        with self.session_factory() as session:
            progress = session.query(UserProgress).filter(UserProgress.username == "default").one_or_none()
            if progress is None:
                session.add(UserProgress(username="default"))
                session.commit()

    def _seed_database(self, target_size: int = 3000) -> None:
        """Seed database with up to 3000 common vocabulary items by topic."""
        with self.session_factory() as session:
            existing_count = session.query(func.count(Vocabulary.id)).scalar() or 0
            if existing_count >= target_size:
                self.logger.info("Vocabulary DB already seeded with %s words.", existing_count)
                return

            self.logger.info("Seeding vocabulary DB from %s to %s records.", existing_count, target_size)
            raw_words = self._load_common_words(limit=target_size * 2)
            existing_words = {
                row[0] for row in session.query(Vocabulary.word).all()
            }

            new_items: List[Vocabulary] = []
            for index, word in enumerate(raw_words):
                cleaned = word.strip().lower()
                if not cleaned.isalpha() or len(cleaned) < 3:
                    continue
                if cleaned in existing_words:
                    continue

                topic = self._classify_topic(cleaned, index)
                new_items.append(
                    Vocabulary(
                        word=cleaned,
                        phonetic="",
                        definition=f"Definition placeholder for '{cleaned}'.",
                        example=f"This is an example sentence using '{cleaned}'.",
                        example_2=f"I often hear '{cleaned}' in daily conversations.",
                        example_3=f"Learning '{cleaned}' helps me improve my English quickly.",
                        image_url=self._build_image_url(cleaned),
                        synonym=f"{cleaned}-related",
                        topic=topic,
                        difficulty=self._infer_difficulty(cleaned),
                        mastery_level=0.0,
                        status="new",
                        repetition_count=0,
                        interval_days=0,
                        priority=random.randint(1, 5),
                    )
                )
                existing_words.add(cleaned)
                if existing_count + len(new_items) >= target_size:
                    break

            if not new_items:
                self.logger.warning("No new words inserted during seeding.")
                return

            session.add_all(new_items)
            session.commit()
            self.logger.info("Seed completed. Inserted %s new words.", len(new_items))

    def _load_common_words(self, limit: int = 3000) -> List[str]:
        """Load common English words from public corpus, fallback to synthetic list."""
        source_url = "https://raw.githubusercontent.com/hermitdave/FrequencyWords/master/content/2018/en/en_50k.txt"
        words: List[str] = []
        try:
            response = requests.get(source_url, timeout=30)
            response.raise_for_status()
            for line in response.text.splitlines():
                parts = line.strip().split()
                if len(parts) >= 2:
                    words.append(parts[0])
                if len(words) >= limit:
                    break
        except requests.RequestException as exc:
            self.logger.warning("Cannot download common words list: %s", exc)

        if len(words) >= limit:
            return words[:limit]

        fallback_words = [f"term{self._to_alpha_token(idx)}" for idx in range(1, limit + 1)]
        return words + fallback_words[: max(0, limit - len(words))]

    def _to_alpha_token(self, index: int) -> str:
        """Convert number to alphabetic token (a, b, ..., aa, ab...)."""
        chars: List[str] = []
        value = max(index, 1)
        while value > 0:
            value, remainder = divmod(value - 1, 26)
            chars.append(chr(97 + remainder))
        return "".join(reversed(chars))

    def _build_image_url(self, keyword: str) -> str:
        """Build stable image URL with deterministic seed."""
        safe_key = "".join(ch for ch in keyword.lower() if ch.isalnum()) or "vocabulary"
        return f"https://picsum.photos/seed/{safe_key}/960/540"

    def _resolve_image_url(self, word: Vocabulary) -> str:
        """Resolve valid image URL and fallback for legacy/empty values."""
        current = (word.image_url or "").strip()
        if not current or current.startswith("https://source.unsplash.com/"):
            return self._build_image_url(word.word)
        return current

    def _classify_topic(self, word: str, index: int) -> str:
        """Classify a word into topic buckets for learning tracks."""
        business_keywords = {"market", "trade", "sale", "finance", "budget", "profit"}
        technology_keywords = {"data", "code", "digital", "network", "system", "cloud"}
        academic_keywords = {"research", "theory", "analysis", "thesis", "study"}
        health_keywords = {"health", "doctor", "patient", "medicine", "mental", "fitness"}
        travel_keywords = {"travel", "flight", "hotel", "tour", "passport", "journey"}

        if any(keyword in word for keyword in business_keywords):
            return "Business"
        if any(keyword in word for keyword in technology_keywords):
            return "Technology"
        if any(keyword in word for keyword in academic_keywords):
            return "Academic"
        if any(keyword in word for keyword in health_keywords):
            return "Health"
        if any(keyword in word for keyword in travel_keywords):
            return "Travel"
        return self.DEFAULT_TOPICS[index % len(self.DEFAULT_TOPICS)]

    def _infer_difficulty(self, word: str) -> str:
        if len(word) <= 5:
            return "Beginner"
        if len(word) <= 8:
            return "Intermediate"
        return "Advanced"

    def _fetch_vocabulary(self, min_words: int = 1, max_words: int = 3) -> List[Vocabulary]:
        """Fetch review-due words first, then unseen words."""
        if min_words < 1 or max_words < min_words:
            raise ValueError("Invalid range for number of words.")

        total_words = random.randint(min_words, max_words)
        now_utc = datetime.now(timezone.utc)
        with self.session_factory() as session:
            topic_values = [topic.strip() for topic in self.topic_filter.split(",") if topic.strip()]
            review_query = session.query(Vocabulary).filter(
                Vocabulary.status == "learned",
                Vocabulary.next_review_at.isnot(None),
                Vocabulary.next_review_at <= now_utc,
            )
            if topic_values:
                review_query = review_query.filter(Vocabulary.topic.in_(topic_values))
            review_words = review_query.order_by(Vocabulary.next_review_at.asc()).limit(total_words).all()

            remaining = total_words - len(review_words)
            if remaining <= 0:
                return review_words

            new_query = session.query(Vocabulary).filter(Vocabulary.status == "new")
            if topic_values:
                new_query = new_query.filter(Vocabulary.topic.in_(topic_values))
            new_words = new_query.order_by(Vocabulary.priority.desc(), func.random()).limit(remaining).all()

            if not new_words and topic_values:
                fallback_words = (
                    session.query(Vocabulary)
                    .filter(Vocabulary.status == "new")
                    .order_by(Vocabulary.priority.desc(), func.random())
                    .limit(remaining)
                    .all()
                )
                new_words = fallback_words

            return review_words + new_words

    def _build_html_template(self, data: List[Vocabulary]) -> str:
        """Build Telegram HTML-formatted content for daily vocabulary."""
        cards: List[str] = []
        for item in data:
            cards.append(
                f"""
<b>{item.word}</b> <i>{item.phonetic}</i>
<b>Topic:</b> {item.topic}
<b>Definition:</b> {item.definition}
<b>Example:</b> <i>{item.example}</i>
                """
            )

        return f"""
<b>Daily English Vocabulary</b>
Here are your 1-3 random words for today:

{chr(10).join(cards)}

Generated by Apache Airflow.
        """

    def _send_telegram_message(self, html_content: str) -> None:
        """Send HTML message to Telegram chat via Bot API."""
        payload = {
            "chat_id": self.telegram_chat_id,
            "text": html_content,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        try:
            response = requests.post(self.telegram_api_url, json=payload, timeout=15)
            response.raise_for_status()
            response_json = response.json()
            if not response_json.get("ok"):
                raise ValueError(f"Telegram API error: {response_json}")
            self.logger.info("Daily vocabulary message sent to Telegram chat %s", self.telegram_chat_id)
        except requests.RequestException as exc:
            self.logger.exception("Failed to send message to Telegram: %s", exc)
            raise

    def _update_word_status(self, word_ids: List[int]) -> None:
        """Mark words as learned and schedule next spaced repetition review."""
        if not word_ids:
            return

        with self.session_factory() as session:
            try:
                with session.begin():
                    now_utc = datetime.now(timezone.utc)
                    progress = (
                        session.query(UserProgress)
                        .filter(UserProgress.username == "default")
                        .one()
                    )
                    rows = (
                        session.query(Vocabulary)
                        .filter(Vocabulary.id.in_(word_ids))
                        .all()
                    )
                    for row in rows:
                        row.status = "learned"
                        row.last_sent_at = now_utc
                        row.repetition_count = (row.repetition_count or 0) + 1
                        row.interval_days = self.spaced_engine.schedule_next(row.repetition_count - 1)
                        row.next_review_at = now_utc + timedelta(days=row.interval_days)
                        row.mastery_level = min(1.0, (row.mastery_level or 0.0) + 0.2)
                    self.gamification_engine.apply_learning_event(progress, len(rows))
                self.logger.info("Updated %s words and gamification progress.", len(word_ids))
            except Exception:
                session.rollback()
                self.logger.exception("Failed to update word status.")
                raise

    def get_progress_snapshot(self) -> Dict[str, int]:
        """Return gamification and progress stats for dashboard rendering."""
        with self.session_factory() as session:
            progress = (
                session.query(UserProgress)
                .filter(UserProgress.username == "default")
                .one()
            )
            total = session.query(func.count(Vocabulary.id)).scalar() or 0
            learned = session.query(func.count(Vocabulary.id)).filter(Vocabulary.status == "learned").scalar() or 0
            new_count = session.query(func.count(Vocabulary.id)).filter(Vocabulary.status == "new").scalar() or 0
            pct = int((learned / total) * 100) if total else 0
            return {
                "total": total,
                "learned": learned,
                "new": new_count,
                "progress_pct": pct,
                "exp": progress.exp,
                "level": progress.level,
                "streak_days": progress.streak_days,
                "daily_goal": progress.daily_goal,
                "daily_learned": progress.daily_learned,
            }

    def generate_story_for_words(self, words: List[str]) -> str:
        """Generate short story from words via AI API or fallback template."""
        if len(words) < 3:
            return f"Today, I practiced the word '{words[0]}' in a tiny story."

        if self.ai_provider == "openai" and self.ai_api_key:
            prompt = (
                "Write a short 4-5 sentence story for English learners. "
                f"Must include these words exactly: {', '.join(words)}."
            )
            headers = {"Authorization": f"Bearer {self.ai_api_key}", "Content-Type": "application/json"}
            payload = {
                "model": self.ai_model,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": 0.7,
            }
            try:
                response = requests.post(self.ai_base_url, headers=headers, json=payload, timeout=20)
                response.raise_for_status()
                content = response.json()["choices"][0]["message"]["content"]
                if content:
                    return content.strip()
            except Exception as exc:
                self.logger.warning("AI story generation failed, using fallback: %s", exc)

        return (
            f"On a bright morning, I saw {words[0]} in action while learning with {words[1]}. "
            f"By the afternoon, {words[2]} helped me remember everything better. "
            "This tiny story made today's vocabulary easier and more fun."
        )

    def generate_practice_session(self, topic: str = "", total_questions: int = 5) -> Dict:
        """Generate one flashcard + one random practice question."""
        with self.session_factory() as session:
            query = session.query(Vocabulary)
            if topic:
                query = query.filter(Vocabulary.topic == topic)
            word = query.order_by(Vocabulary.mastery_level.asc(), func.random()).first()
            if word is None:
                return {"ok": False, "message": "No vocabulary available for practice."}

            examples = [word.example, word.example_2, word.example_3]
            examples = [s for s in examples if s]
            while len(examples) < 3:
                examples.append(f"Practice sentence with {word.word}.")

            question_type = random.choice(["multiple_choice", "fill_blank", "synonym_match"])
            question_payload = self._build_question_payload(session, word, question_type, examples)

            return {
                "ok": True,
                "flashcard": {
                    "id": word.id,
                    "word": word.word,
                    "phonetic": word.phonetic or f"/{word.word}/",
                    "definition": word.definition,
                    "examples": examples[:3],
                    "image_url": self._resolve_image_url(word),
                    "mastery_level": round(word.mastery_level or 0.0, 2),
                    "difficulty": word.difficulty,
                    "topic": word.topic,
                },
                "question": question_payload,
                "meta": {"total_questions": total_questions},
            }

    def _build_question_payload(self, session: Session, word: Vocabulary, question_type: str, examples: List[str]) -> Dict:
        if question_type == "multiple_choice":
            distractors = (
                session.query(Vocabulary.definition)
                .filter(Vocabulary.id != word.id)
                .order_by(func.random())
                .limit(3)
                .all()
            )
            choices = [word.definition] + [row[0] for row in distractors]
            random.shuffle(choices)
            return {
                "type": question_type,
                "prompt": f"Choose the correct meaning of '{word.word}' in context: {examples[0]}",
                "choices": choices,
                "correct_answer": word.definition,
                "explanation": f"'{word.word}' means: {word.definition}",
            }
        if question_type == "fill_blank":
            sentence = examples[0].replace(word.word, "_____")
            return {
                "type": question_type,
                "prompt": f"Fill in the blank: {sentence}",
                "choices": [],
                "correct_answer": word.word,
                "explanation": f"The correct spelling is '{word.word}'.",
            }

        synonym_options = (
            session.query(Vocabulary.synonym)
            .filter(Vocabulary.id != word.id)
            .order_by(func.random())
            .limit(3)
            .all()
        )
        correct_synonym = word.synonym or f"{word.word}-related"
        choices = [correct_synonym] + [row[0] for row in synonym_options if row[0]]
        choices = [c for c in choices if c]
        while len(choices) < 4:
            choices.append(f"{word.word}-alt-{len(choices)}")
        choices = choices[:4]
        random.shuffle(choices)
        return {
            "type": "synonym_match",
            "prompt": f"Select a synonym/related word for '{word.word}'",
            "choices": choices,
            "correct_answer": correct_synonym,
            "explanation": f"A close synonym of '{word.word}' is '{correct_synonym}'.",
        }

    def update_mastery_level(self, word_id: int, is_correct: bool) -> Dict[str, int | float]:
        """Update mastery level and spaced repetition based on practice result."""
        with self.session_factory() as session:
            with session.begin():
                progress = (
                    session.query(UserProgress)
                    .filter(UserProgress.username == "default")
                    .one()
                )
                word = session.query(Vocabulary).filter(Vocabulary.id == word_id).one()
                now_utc = datetime.now(timezone.utc)

                if is_correct:
                    word.mastery_level = min(1.0, (word.mastery_level or 0.0) + 0.1)
                    word.repetition_count = (word.repetition_count or 0) + 1
                    word.interval_days = self.spaced_engine.schedule_next(word.repetition_count - 1)
                    word.next_review_at = now_utc + timedelta(days=word.interval_days)
                    self.gamification_engine.apply_learning_event(progress, 1)
                else:
                    word.mastery_level = max(0.0, (word.mastery_level or 0.0) - 0.08)
                    word.next_review_at = now_utc + timedelta(days=1)

            return {
                "word_id": word_id,
                "mastery_level": round(word.mastery_level, 2),
                "exp": progress.exp,
                "level": progress.level,
                "daily_learned": progress.daily_learned,
                "daily_goal": progress.daily_goal,
            }

    def execute_daily_task(self) -> None:
        """Main entry point: seed DB, send new words, then update status."""
        self.logger.info("Starting daily English learning task.")
        self._seed_database(target_size=3000)
        vocab_items = self._fetch_vocabulary(min_words=1, max_words=3)
        if not vocab_items:
            self.logger.info("No new words left for today. Skipping send.")
            return

        html_content = self._build_html_template(vocab_items)
        self._send_telegram_message(html_content)
        self._update_word_status([item.id for item in vocab_items])
        self.logger.info("Daily English learning task completed successfully.")

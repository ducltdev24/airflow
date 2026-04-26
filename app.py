from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List

from flask import Flask, jsonify, render_template, request
from sqlalchemy import func
from scripts.models import UserProgress, Vocabulary
from scripts.vocabulary_service import EnglishLearningService

app = Flask(__name__)


@dataclass
class DashboardSummary:
    total: int
    learned: int
    new: int
    progress_pct: int
    exp: int
    level: int
    streak_days: int
    daily_goal: int
    daily_learned: int


def _compute_summary(service: EnglishLearningService) -> DashboardSummary:
    snapshot = service.get_progress_snapshot()
    return DashboardSummary(**snapshot)


def _fetch_today_words(service: EnglishLearningService, limit: int = 3) -> List[Vocabulary]:
    with service.session_factory() as session:
        return (
            session.query(Vocabulary)
            .filter(Vocabulary.status == "new")
            .order_by(Vocabulary.priority.desc(), func.random())
            .limit(limit)
            .all()
        )


def _fetch_table_words(service: EnglishLearningService, limit: int = 30) -> List[Vocabulary]:
    keyword = request.args.get("q", "").strip().lower()
    difficulty = request.args.get("difficulty", "").strip()
    with service.session_factory() as session:
        query = (
            session.query(Vocabulary)
        )
        if keyword:
            query = query.filter(Vocabulary.word.ilike(f"%{keyword}%"))
        if difficulty:
            query = query.filter(Vocabulary.difficulty == difficulty)
        return query.order_by(Vocabulary.status.asc(), Vocabulary.priority.desc(), Vocabulary.id.asc()).limit(limit).all()


@app.get("/")
def index() -> str:
    service = EnglishLearningService()
    summary = _compute_summary(service)
    today_words = _fetch_today_words(service, limit=3)
    table_words = _fetch_table_words(service, limit=30)
    return render_template(
        "index.html",
        summary=summary,
        today_words=today_words,
        table_words=table_words,
        query=request.args.get("q", ""),
        difficulty=request.args.get("difficulty", ""),
    )


@app.post("/send-manual/<int:word_id>")
def send_manual(word_id: int):
    service = EnglishLearningService()
    with service.session_factory() as session:
        word = session.query(Vocabulary).filter(Vocabulary.id == word_id).one_or_none()
        if word is None:
            return jsonify({"ok": False, "message": "Word not found"}), 404

        today_words = _fetch_today_words(service, limit=3)
        story = service.generate_story_for_words([w.word for w in today_words] if today_words else [word.word])
        html_content = service._build_html_template([word]) + f"\n\n<b>Story:</b>\n{story}"
        service._send_telegram_message(html_content)
        service._update_word_status([word.id])
        progress = (
            session.query(UserProgress)
            .filter(UserProgress.username == "default")
            .one()
        )
    return jsonify(
        {
            "ok": True,
            "message": "Word sent successfully",
            "story": story,
            "level": progress.level,
            "exp": progress.exp,
            "streak_days": progress.streak_days,
            "daily_goal": progress.daily_goal,
            "daily_learned": progress.daily_learned,
        }
    )


@app.get("/api/stats")
def api_stats():
    service = EnglishLearningService()
    summary = _compute_summary(service)
    payload: Dict[str, int] = {
        "total": summary.total,
        "learned": summary.learned,
        "new": summary.new,
        "progress_pct": summary.progress_pct,
    }
    return jsonify(payload)


@app.get("/practice")
def practice_view():
    service = EnglishLearningService()
    topic = request.args.get("topic", "").strip()
    session_payload = service.generate_practice_session(topic=topic)
    if not session_payload.get("ok"):
        return render_template("practice_module.html", practice=None, error=session_payload.get("message", "No data"))
    return render_template("practice_module.html", practice=session_payload, error="")


@app.post("/submit-answer")
def submit_answer():
    payload = request.get_json(silent=True) or {}
    word_id = int(payload.get("word_id", 0))
    answer = str(payload.get("answer", "")).strip().lower()
    correct_answer = str(payload.get("correct_answer", "")).strip().lower()
    question_type = str(payload.get("question_type", "")).strip()
    explanation = str(payload.get("explanation", ""))

    is_correct = answer == correct_answer
    service = EnglishLearningService()
    progress = service.update_mastery_level(word_id=word_id, is_correct=is_correct)
    feedback = (
        "Great job! Correct answer."
        if is_correct
        else f"Not quite. {explanation}"
    )
    return jsonify(
        {
            "ok": True,
            "is_correct": is_correct,
            "feedback": feedback,
            "question_type": question_type,
            "progress": progress,
        }
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)

# Airflow Daily English Learning

Du an nay su dung Apache Airflow chay bang Docker de:
- Moi ngay luc 8:00 sang (UTC+7), lay ngau nhien 1-3 tu vung tieng Anh.
- Moi tu gom: Word, Phonetic, Definition, Example.
- Gui thong diep HTML len Telegram chat cua ban.
- Quan ly trang thai hoc tap bang SQLAlchemy ORM (`new` -> `learned`).
- Tu dong seed 3000 tu vung pho bien theo nhieu topic.

## 1) Cau truc thu muc

```text
airflow/
├─ dags/
│  └─ daily_english_learning.py
├─ logs/
├─ plugins/
├─ data/
├─ scripts/
│  ├─ __init__.py
│  └─ vocabulary_service.py
├─ .env.example
├─ docker-compose.yaml
└─ requirements.txt
```

## 2) Cau hinh bien moi truong

1. Tao file `.env` tu mau:

```bash
cp .env.example .env
```

Neu ban dung PowerShell:

```powershell
Copy-Item .env.example .env
```

2. Cap nhat `.env`:
- `TELEGRAM_BOT_TOKEN`: token bot Telegram.
- `TELEGRAM_CHAT_ID`: chat id nhan bai hoc.
- `VOCAB_DB_URL`: duong dan DB (mac dinh SQLite trong container).
- `VOCAB_TOPIC_FILTER`: loc topic (vi du `Business,Technology`), bo trong de lay tat ca.

## 3) Huong dan Telegram bot

1. Mo Telegram, tim `@BotFather`.
2. Tao bot bang lenh `/newbot`, copy token bot.
3. Them bot vao group/chat muon nhan tu vung.
4. Gui it nhat 1 tin nhan trong chat do.
5. Lay `chat_id` bang API:

```bash
https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/getUpdates
```

6. Dien `TELEGRAM_BOT_TOKEN` va `TELEGRAM_CHAT_ID` vao `.env`.

## 4) Khoi dong he thong

```bash
docker compose up airflow-init
docker compose up -d
```

Airflow UI: `http://localhost:18080`
- Username: `admin`
- Password: `admin`

## 5) Kiem tra DAG

1. Vao Airflow UI, tim DAG: `daily_english_learning`.
2. Bat DAG (neu chua bat).
3. Bam `Trigger DAG` de test gui Telegram ngay.
4. Kiem tra Telegram chat da cau hinh.

## 6) Lich chay

- DAG dang de timezone `Asia/Ho_Chi_Minh`.
- `schedule`: `0 8 * * *` (8:00 sang moi ngay, UTC+7).

## 7) Database va tracking hoc tap

- Bang ORM: `Vocabulary`
  - `id`, `word`, `phonetic`, `definition`, `example`, `topic`, `status`, `last_sent_at`, `priority`.
- Lan chay dau, service se tu dong seed den 3000 tu.
- Moi lan DAG thanh cong:
  1) Lay 1-3 tu co `status='new'`
  2) Gui Telegram
  3) Cap nhat thanh `status='learned'` + `last_sent_at`

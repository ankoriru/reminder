import os
import hmac
import hashlib
import sqlite3
from lowmem import lazy
pd = lazy("pandas")   # pandas (около 50 МиБ) загружается только при импорте и выгрузке Excel
import io
import asyncio
import threading
from datetime import datetime, timedelta
import pytz

from flask import Flask, render_template, request, redirect, session, flash, url_for, send_file
from aiogram import Bot
from apscheduler.schedulers.background import BackgroundScheduler

# --- ИИ ИНТЕГРАЦИЯ ---
try:
    from openai import OpenAI
    OPENAI_AVAILABLE = True
except ImportError:
    OPENAI_AVAILABLE = False
    print("[WARNING] OpenAI not installed. AI features disabled.")


# --- КОНФИГУРАЦИЯ ---
TOKEN = os.getenv('TOKEN')
CHAT_ID = os.getenv('CHAT_ID')
ADMIN_PASSWORD = os.getenv('ADMIN_PASSWORD')

# ИИ конфигурация (VseGPT - доступен из РФ)
VSEGPT_API_KEY = os.getenv('VSEGPT_API_KEY')
VSEGPT_MODEL = os.getenv('VSEGPT_MODEL', 'gpt-4o-mini')  # gpt-4o-mini, gpt-4o, claude-3-5-sonnet и др.
VSEGPT_BASE_URL = "https://api.vsegpt.ru/v1"

DB_PATH = os.path.join(os.getenv('DATA_DIR', '/data'), 'bot_database.db')
MSK = pytz.timezone('Europe/Moscow')

# Инициализация VseGPT клиента (OpenAI-совместимый API)
ai_client = None
if OPENAI_AVAILABLE and VSEGPT_API_KEY:
    ai_client = OpenAI(
        api_key=VSEGPT_API_KEY,
        base_url=VSEGPT_BASE_URL
    )
    print(f"[INIT] VseGPT initialized with model: {VSEGPT_MODEL}")
elif not VSEGPT_API_KEY:
    print("[INIT] VSEGPT_API_KEY not set. AI features disabled.")

app = Flask(__name__)


def _load_secret_key() -> bytes:
    """Ключ подписи сессий хранится в /data: раньше он создавался заново при каждом запуске,
    и после любого перезапуска или выкладки приходилось входить снова."""
    import secrets
    from pathlib import Path
    path = Path(os.getenv("DATA_DIR", "/data")) / "flask_secret_key"
    try:
        key = path.read_bytes()
        if len(key) >= 32:
            return key
    except OSError:
        pass
    key = secrets.token_bytes(48)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(key)
        os.chmod(path, 0o600)
    except OSError as e:
        print(f"[INIT] не удалось сохранить ключ сессий: {e}")
    return key


app.secret_key = os.getenv("FLASK_SECRET_KEY", "").encode() or _load_secret_key()
LOGIN_DAYS = int(os.getenv("LOGIN_DAYS", "90"))        # вход запоминается на 3 месяца
app.config.update(
    PERMANENT_SESSION_LIFETIME=timedelta(days=LOGIN_DAYS),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.getenv("SESSION_COOKIE_SECURE", "1") == "1",
)


def _password_hash() -> str:
    """В cookie хранится не пароль, а его HMAC-SHA256 с ключом сессий. Если пароль в настройках
    сменить, все сохранённые входы перестают действовать."""
    return hmac.new(app.secret_key, (ADMIN_PASSWORD or "").encode(), hashlib.sha256).hexdigest()


@app.before_request
def _check_saved_login():
    if session.get("logged_in") and not hmac.compare_digest(session.get("pwh", ""), _password_hash()):
        session.clear()

# Фильтр Jinja2 для отображения только ДД.ММ
def extract_dm(val):
    """Извлекает ДД.ММ из любого формата даты"""
    if not val:
        return ""
    try:
        val_str = str(val).strip()
        # Если уже в формате ДД.ММ
        if len(val_str) == 5 and val_str[2] == '.':
            return val_str
        # Если в формате ДД.ММ.ГГГГ или ДД.ММ.ГГ
        if '.' in val_str:
            parts = val_str.split('.')
            if len(parts) >= 2:
                return f"{parts[0]}.{parts[1]}"
        # Если в формате ГГГГ-ММ-ДД или ГГГГ-ММ-ДД ЧЧ:ММ:СС
        if '-' in val_str:
            parts = val_str.split('-')
            if len(parts) >= 3:
                day = parts[2].split()[0]  # Убираем время если есть
                return f"{day}.{parts[1]}"
        return val_str[:5] if len(val_str) >= 5 else val_str
    except Exception:
        return str(val)[:5] if val else ""

app.jinja_env.filters['dm'] = extract_dm

# Инициализация бота
bot = None
if TOKEN:
    bot = Bot(token=TOKEN)

# --- EVENT LOOP ---
bot_loop = asyncio.new_event_loop()

def start_bot_loop(loop):
    asyncio.set_event_loop(loop)
    loop.run_forever()

threading.Thread(target=start_bot_loop, args=(bot_loop,), daemon=True).start()

# Обработчики уже отправленных ботом сообщений. Telegram не присылает боту его собственные
# сообщения, поэтому мост в eXpress подписывается здесь (см. bridge.register).
SENT_HOOKS = []


def _after_send(fut):
    try:
        msg = fut.result()
    except Exception as e:
        print(f"[ERROR] Send failed: {e}")
        return
    for hook in SENT_HOOKS:
        try:
            hook(msg)
        except Exception as e:
            print(f"[ERROR] Sent hook failed: {e}")


def send_msg_threadsafe(text):
    """Безопасная отправка сообщения"""
    if bot and CHAT_ID:
        try:
            fut = asyncio.run_coroutine_threadsafe(bot.send_message(CHAT_ID, text, parse_mode='HTML'), bot_loop)
            fut.add_done_callback(_after_send)
        except Exception as e:
            print(f"[ERROR] Send failed: {e}")

# --- ИИ ФУНКЦИИ ---
def generate_ai_message(prompt_template, context=None):
    """Генерация сообщения через VseGPT (доступен из РФ)"""
    if not ai_client:
        print("[AI ERROR] VseGPT not configured. Set VSEGPT_API_KEY.")
        return None

    try:
        system_prompt = """Ты - корпоративный ассистент для рабочего чата Telegram. 
Твоя задача - создавать краткие, дружелюбные и информативные сообщения для коллег.
Используй эмодзи уместно. Сообщение должно быть на русском языке.
Будь профессиональным, но тёплым тоном."""

        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": prompt_template}
        ]

        if context:
            messages.insert(1, {"role": "user", "content": f"Контекст: {context}"})

        response = ai_client.chat.completions.create(
            model=VSEGPT_MODEL,
            messages=messages,
            max_tokens=500,
            temperature=0.7
        )

        message = response.choices[0].message.content.strip()
        print(f"[AI] Generated message: {message[:100]}...")
        return message

    except Exception as e:
        print(f"[AI ERROR] {e}")
        return None

def generate_birthday_message(name, position, department):
    """Генерация поздравления с днём рождения"""
    prompt = f"""Напиши поздравление с днём рождения для коллеги:
Имя: {name}
Должность: {position}
Отдел: {department}

Требования:
- Начни с эмодзи 🎉
- Поздравь тепло и по-дружески
- Упомяни должность и отдел
- Пожелай успехов в работе и личной жизни
- Максимум 4-5 предложений"""

    return generate_ai_message(prompt)

def generate_reminder_message(task_description, urgency="normal"):
    """Генерация напоминания о задаче"""
    urgency_text = {
        "high": "СРОЧНО!",
        "normal": "Напоминание:",
        "low": "Не забудьте:"
    }.get(urgency, "Напоминание:")

    prompt = f"""{urgency_text} {task_description}

Напиши краткое напоминание для рабочего чата.
- Используй эмодзи 💡 или ⚠️
- Будь лаконичным (2-3 предложения)
- Укажи важность задачи"""

    return generate_ai_message(prompt)

def generate_daily_summary(tasks, events, birthdays):
    """Генерация ежедневной сводки"""
    context = f"""Задачи на сегодня: {tasks}
События: {events}
Дни рождения: {birthdays}"""

    prompt = """Напиши утреннюю сводку для рабочего чата.
Структура:
📅 Доброе утро! Сегодня {дата}

🎯 Задачи:
[список]

📢 События:
[список]

🎉 Дни рождения:
[список или "Сегодня никто не празднует"]

Хорошего дня! 💪"""

    return generate_ai_message(prompt, context)

# --- DATABASE ---
def get_db_connection():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with get_db_connection() as conn:
        conn.execute('''CREATE TABLE IF NOT EXISTS birthdays 
            (id INTEGER PRIMARY KEY AUTOINCREMENT, full_name TEXT, pos TEXT, dep TEXT, bday TEXT)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS events 
            (id INTEGER PRIMARY KEY AUTOINCREMENT, event_name TEXT, reminder_text TEXT, dt TEXT, is_sent INTEGER DEFAULT 0)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS custom_tasks 
            (id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, dt TEXT, period TEXT, weekdays TEXT, last_sent TEXT)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS sent_log 
            (id INTEGER PRIMARY KEY AUTOINCREMENT, type TEXT, ref_id INTEGER, sent_date TEXT, UNIQUE(type, ref_id, sent_date))''')

        # Таблица для ИИ-задач с расширенной периодичностью
        conn.execute('''CREATE TABLE IF NOT EXISTS ai_tasks 
            (id INTEGER PRIMARY KEY AUTOINCREMENT, 
             name TEXT, 
             prompt_template TEXT, 
             context TEXT, 
             schedule_time TEXT, 
             schedule_date TEXT,
             period TEXT, 
             weekdays TEXT,
             month_day TEXT,
             is_active INTEGER DEFAULT 1,
             last_sent TEXT)''')
        
        # Migrations для расширения существующей таблицы ai_tasks
        cursor = conn.execute("PRAGMA table_info(ai_tasks)")
        cols = [row[1] for row in cursor.fetchall()]
        
        if 'schedule_date' not in cols:
            conn.execute("ALTER TABLE ai_tasks ADD COLUMN schedule_date TEXT")
        if 'weekdays' not in cols:
            conn.execute("ALTER TABLE ai_tasks ADD COLUMN weekdays TEXT")
        if 'month_day' not in cols:
            conn.execute("ALTER TABLE ai_tasks ADD COLUMN month_day TEXT")
        
        # Migrations для других таблиц
        cursor_e = conn.execute("PRAGMA table_info(events)")
        cols_e = [row[1] for row in cursor_e.fetchall()]
        if 'is_sent' not in cols_e:
            conn.execute("ALTER TABLE events ADD COLUMN is_sent INTEGER DEFAULT 0")
        
        cursor_c = conn.execute("PRAGMA table_info(custom_tasks)")
        cols_c = [row[1] for row in cursor_c.fetchall()]
        if 'weekdays' not in cols_c:
            conn.execute("ALTER TABLE custom_tasks ADD COLUMN weekdays TEXT")
        if 'last_sent' not in cols_c:
            conn.execute("ALTER TABLE custom_tasks ADD COLUMN last_sent TEXT")
        
        conn.commit()

def is_already_sent_today(conn, notif_type, ref_id, today_str):
    """Проверка, было ли уже отправлено уведомление сегодня"""
    cursor = conn.execute(
        "SELECT 1 FROM sent_log WHERE type = ? AND ref_id = ? AND sent_date = ?",
        (notif_type, ref_id, today_str)
    )
    return cursor.fetchone() is not None

def mark_as_sent(conn, notif_type, ref_id, today_str):
    """Отметить уведомление как отправленное"""
    try:
        conn.execute(
            "INSERT OR IGNORE INTO sent_log (type, ref_id, sent_date) VALUES (?, ?, ?)",
            (notif_type, ref_id, today_str)
        )
        conn.commit()
    except:
        pass

# --- SCHEDULER ---
def check_and_send():
    """Проверка и отправка уведомлений"""
    now = datetime.now(MSK)
    now_dm = now.strftime("%d.%m")
    today_str = now.strftime("%Y-%m-%d")
    current_weekday = now.weekday()
    now_time_hm = now.strftime("%H:%M")
    current_day = now.day
    
    conn = get_db_connection()
    try:
        # 1. BIRTHDAYS (09:00 MSK)
        if now.hour == 9 and now.minute <= 5:
            celebrants = conn.execute("SELECT * FROM birthdays").fetchall()
            birthday_people = []
            
            for person in celebrants:
                bday_str = str(person['bday']).strip() if person['bday'] else ""
                bday_dm = extract_dm(bday_str)
                if bday_dm == now_dm:
                    if not is_already_sent_today(conn, 'birthday', person['id'], today_str):
                        birthday_people.append(person)
            
            if birthday_people:
                msg_lines = ["🎉🫶🏼 Сегодня день рождения наших коллег:"]
                for person in birthday_people:
                    msg_lines.append(f"• <b>{person['full_name']}</b>, {person['pos']}, {person['dep']}")
                    mark_as_sent(conn, 'birthday', person['id'], today_str)
                msg_lines.append("Поздравляем 😊🎊")
                send_msg_threadsafe("\n".join(msg_lines))
        
        # 2. EVENTS
        events = conn.execute("SELECT * FROM events WHERE is_sent = 0").fetchall()
        for event in events:
            try:
                event_dt_str = event['dt']
                if not event_dt_str:
                    continue
                
                event_dt = datetime.strptime(event_dt_str, "%d.%m.%Y %H:%M:%S")
                now_naive = now.replace(tzinfo=None)
                
                if event_dt <= now_naive:
                    send_msg_threadsafe(event['reminder_text'])
                    conn.execute("UPDATE events SET is_sent = 1 WHERE id = ?", (event['id'],))
                    conn.commit()
            except:
                pass
        
        # 3. CUSTOM TASKS
        custom_tasks = conn.execute("SELECT * FROM custom_tasks").fetchall()
        for task in custom_tasks:
            try:
                task_dt_str = str(task['dt']).strip() if task['dt'] else ""
                if not task_dt_str:
                    continue
                
                period = task['period']
                weekdays_str = task['weekdays'] or ""
                last_sent = task['last_sent']
                task_time = task_dt_str.split(' ')[1] if ' ' in task_dt_str else ""
                current_minute = now.strftime("%d.%m.%Y %H:%M")
                
                if last_sent == current_minute:
                    continue
                
                should_send = False
                
                if period == 'once':
                    should_send = task_dt_str == current_minute
                elif period == 'daily':
                    should_send = task_time == now_time_hm
                elif period == 'workdays':
                    should_send = current_weekday < 5 and task_time == now_time_hm
                elif period == 'weekdays':
                    selected_days = weekdays_str.split(',') if weekdays_str else []
                    should_send = str(current_weekday) in selected_days and task_time == now_time_hm
                elif period == 'weekly':
                    task_start = datetime.strptime(task_dt_str, "%d.%m.%Y %H:%M")
                    should_send = task_start.weekday() == current_weekday and task_time == now_time_hm
                elif period == 'monthly':
                    task_start = datetime.strptime(task_dt_str, "%d.%m.%Y %H:%M")
                    should_send = task_start.day == now.day and task_time == now_time_hm
                elif period == 'yearly':
                    task_start = datetime.strptime(task_dt_str, "%d.%m.%Y %H:%M")
                    task_dm = task_start.strftime("%d.%m")
                    now_dm_check = now.strftime("%d.%m")
                    should_send = task_dm == now_dm_check and task_time == now_time_hm
                
                if should_send:
                    send_msg_threadsafe(task['text'])
                    conn.execute("UPDATE custom_tasks SET last_sent = ? WHERE id = ?", (current_minute, task['id']))
                    conn.commit()
                    
                    if period == 'once':
                        conn.execute("DELETE FROM custom_tasks WHERE id = ?", (task['id'],))
                        conn.commit()
            except:
                pass

        # 4. AI TASKS (ИИ-задачи) - РАСШИРЕННАЯ ПЕРИОДИЧНОСТЬ
        ai_tasks_list = conn.execute("SELECT * FROM ai_tasks WHERE is_active = 1").fetchall()
        for task in ai_tasks_list:
            try:
                task_time = task['schedule_time']  # формат "HH:MM"
                period = task['period']
                weekdays_str = task['weekdays'] or ""
                month_day = task['month_day']
                schedule_date = task['schedule_date']
                last_sent = task['last_sent']
                
                # Проверяем время
                if task_time != now_time_hm:
                    continue
                
                # Проверяем, не отправляли ли уже сегодня
                if last_sent == today_str:
                    continue
                
                should_send = False
                
                if period == 'once':
                    # Точечная разовая задача: проверяем дату и время
                    if schedule_date:
                        should_send = schedule_date == today_str
                    else:
                        should_send = True  # Если дата не указана, отправляем сегодня
                
                elif period == 'daily':
                    should_send = True
                
                elif period == 'workdays':
                    should_send = current_weekday < 5  # Пн-Пт (0-4)
                
                elif period == 'weekdays':
                    # По выбранным дням недели
                    selected_days = weekdays_str.split(',') if weekdays_str else []
                    should_send = str(current_weekday) in selected_days
                
                elif period == 'weekly':
                    # Еженедельно в тот же день недели, что и начальная дата
                    if schedule_date:
                        start_dt = datetime.strptime(schedule_date, "%Y-%m-%d")
                        should_send = start_dt.weekday() == current_weekday
                    else:
                        should_send = True
                
                elif period == 'monthly':
                    # Раз в месяц: проверяем день месяца
                    if month_day:
                        should_send = int(month_day) == current_day
                    elif schedule_date:
                        start_dt = datetime.strptime(schedule_date, "%Y-%m-%d")
                        should_send = start_dt.day == current_day
                    else:
                        should_send = True
                
                elif period == 'yearly':
                    # Раз в год
                    if schedule_date:
                        start_dt = datetime.strptime(schedule_date, "%Y-%m-%d")
                        task_dm = start_dt.strftime("%d.%m")
                        now_dm_check = now.strftime("%d.%m")
                        should_send = task_dm == now_dm_check
                    else:
                        should_send = True
                
                if should_send:
                    # Генерируем сообщение через ИИ
                    message = generate_ai_message(task['prompt_template'], task['context'])
                    if message:
                        # Отправляем только сгенерированное ИИ сообщение, без заголовка
                        send_msg_threadsafe(message)
                        # Обновляем last_sent
                        conn.execute(
                            "UPDATE ai_tasks SET last_sent = ? WHERE id = ?",
                            (today_str, task['id'])
                        )
                        conn.commit()
                        
                        # Если разовая задача — деактивируем
                        if period == 'once':
                            conn.execute("UPDATE ai_tasks SET is_active = 0 WHERE id = ?", (task['id'],))
                            conn.commit()
            except Exception as e:
                print(f"[AI TASK ERROR] Task {task.get('id', 'unknown')}: {e}")
                continue
                
    finally:
        conn.close()

# --- HELPERS ---
def normalize_bday_date(val):
    if pd.isna(val):
        return ""
    try:
        val_str = str(val).strip()
        if len(val_str) == 5 and val_str[2] == '.':
            return val_str
        formats = ["%d.%m.%Y", "%Y-%m-%d", "%d/%m/%Y", "%d.%m"]
        for fmt in formats:
            try:
                dt_obj = datetime.strptime(val_str, fmt)
                return dt_obj.strftime("%d.%m")
            except:
                continue
        return val_str
    except:
        return str(val).strip()

def normalize_event_datetime(val):
    if pd.isna(val):
        return ""
    try:
        if isinstance(val, datetime):
            return val.strftime("%d.%m.%Y %H:%M:%S")
        val_str = str(val).strip()
        formats = [
            "%d.%m.%Y %H:%M:%S",
            "%d.%m.%Y %H:%M",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M",
            "%d.%m.%y %H:%M",
            "%d.%m.%y %H:%M:%S"
        ]
        for fmt in formats:
            try:
                dt_obj = datetime.strptime(val_str, fmt)
                return dt_obj.strftime("%d.%m.%Y %H:%M:%S")
            except:
                continue
        return val_str
    except:
        return str(val).strip()

def read_data_file(file):
    filename = file.filename.lower()
    try:
        if filename.endswith('.csv'):
            for encoding in ['utf-8', 'cp1251', 'latin1']:
                try:
                    file.seek(0)
                    df = pd.read_csv(file, encoding=encoding)
                    break
                except:
                    continue
            else:
                raise ValueError("Cannot read CSV")
        elif filename.endswith(('.xlsx', '.xls')):
            df = pd.read_excel(file, engine='openpyxl')
        else:
            raise ValueError("Unsupported format")
        df = df.dropna(how='all')
        return df
    except Exception as e:
        raise e

def get_period_display(period, weekdays=None, month_day=None):
    period_names = {
        'once': 'Один раз',
        'daily': 'Каждый день',
        'workdays': 'Рабочие дни (Пн-Пт)',
        'weekdays': 'Выбранные дни',
        'weekly': 'Каждую неделю',
        'monthly': 'Каждый месяц',
        'yearly': 'Каждый год'
    }
    
    base_name = period_names.get(period, period)
    
    if period == 'weekdays' and weekdays:
        day_names = {
            '0': 'Пн', '1': 'Вт', '2': 'Ср', '3': 'Чт', 
            '4': 'Пт', '5': 'Сб', '6': 'Вс'
        }
        days = [day_names.get(d, d) for d in weekdays.split(',') if d]
        base_name += f" ({', '.join(days)})"
    
    if period == 'monthly' and month_day:
        base_name += f" ({month_day} число)"
    
    return base_name

def get_weekday_name(day_num):
    """Получить название дня недели по номеру"""
    names = {
        '0': 'Понедельник',
        '1': 'Вторник', 
        '2': 'Среда',
        '3': 'Четверг',
        '4': 'Пятница',
        '5': 'Суббота',
        '6': 'Воскресенье'
    }
    return names.get(str(day_num), day_num)

# --- ROUTES ---
@app.route('/test_send/<type>')
def test_send(type):
    test_msg = f"🛠 Тест связи ({type}): Бот работает стабильно!"
    send_msg_threadsafe(test_msg)
    flash(f"Тестовое сообщение ({type}) отправлено в Telegram!")
    return redirect(url_for('index'))

@app.route('/')
def index():
    if not session.get('logged_in'):
        return redirect(url_for('login'))
    
    conn = get_db_connection()
    try:
        bdays = conn.execute("SELECT * FROM birthdays ORDER BY full_name").fetchall()
        # Двойная сортировка: сначала не отправленные (по возрастанию даты), затем отправленные (тоже по возрастанию).
        # dt хранится как "ДД.ММ.ГГГГ ЧЧ:ММ:СС" — пересобираем в "ГГГГ-ММ-ДД ЧЧ:ММ:СС" для хронологического порядка.
        events = conn.execute("""
            SELECT * FROM events
            ORDER BY is_sent ASC,
                     substr(dt, 7, 4) || '-' || substr(dt, 4, 2) || '-' || substr(dt, 1, 2) || ' ' || substr(dt, 12) ASC
        """).fetchall()
        customs = conn.execute("SELECT * FROM custom_tasks ORDER BY dt ASC").fetchall()
    finally:
        conn.close()
    
    return render_template('index.html', bdays=bdays, evs=events, customs=customs, get_period_display=get_period_display)

@app.route('/upload_dr', methods=['POST'])
def upload_dr():
    if not session.get('logged_in'):
        return redirect(url_for('login'))
    
    file = request.files.get('file')
    if not file:
        flash("Файл не выбран!")
        return redirect(url_for('index'))
    
    try:
        df = read_data_file(file)
        if len(df.columns) < 4:
            flash("Ошибка: файл должен содержать минимум 4 столбца")
            return redirect(url_for('index'))
        
        conn = get_db_connection()
        try:
            conn.execute("DELETE FROM birthdays")
            count = 0
            for _, row in df.iterrows():
                full_name = str(row.iloc[0]).strip() if pd.notna(row.iloc[0]) else ""
                pos = str(row.iloc[1]).strip() if pd.notna(row.iloc[1]) else ""
                dep = str(row.iloc[2]).strip() if pd.notna(row.iloc[2]) else ""
                bday = normalize_bday_date(row.iloc[3])
                if full_name:
                    conn.execute(
                        "INSERT INTO birthdays (full_name, pos, dep, bday) VALUES (?,?,?,?)",
                        (full_name, pos, dep, bday)
                    )
                    count += 1
            conn.commit()
            flash(f"✅ Список дней рождения обновлен! Загружено: {count}")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}")
    
    return redirect(url_for('index'))

# --- BIRTHDAYS CRUD ---
def validate_bday_format(bday):
    """Проверка формата ДД.ММ и корректности даты"""
    if not bday or len(bday) != 5 or bday[2] != '.':
        return False
    try:
        datetime.strptime(bday, "%d.%m")
        return True
    except ValueError:
        return False

@app.route('/add_birthday', methods=['POST'])
def add_birthday():
    """Добавление записи о дне рождения вручную"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    try:
        full_name = request.form.get('full_name', '').strip()
        pos = request.form.get('pos', '').strip()
        dep = request.form.get('dep', '').strip()
        bday = normalize_bday_date(request.form.get('bday', ''))

        if not full_name:
            flash("❌ Укажите фамилию и имя!", 'error')
            return redirect(url_for('index'))

        if not validate_bday_format(bday):
            flash("❌ Дата должна быть в формате ДД.ММ (например, 15.03)", 'error')
            return redirect(url_for('index'))

        conn = get_db_connection()
        try:
            conn.execute(
                "INSERT INTO birthdays (full_name, pos, dep, bday) VALUES (?,?,?,?)",
                (full_name, pos, dep, bday)
            )
            conn.commit()
            flash(f"✅ {full_name} добавлен(а) в список дней рождения!")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}", 'error')

    return redirect(url_for('index'))

@app.route('/edit_birthday/<int:id>', methods=['POST'])
def edit_birthday(id):
    """Редактирование записи о дне рождения"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    try:
        full_name = request.form.get('full_name', '').strip()
        pos = request.form.get('pos', '').strip()
        dep = request.form.get('dep', '').strip()
        bday = normalize_bday_date(request.form.get('bday', ''))

        if not full_name:
            flash("❌ Укажите фамилию и имя!", 'error')
            return redirect(url_for('index'))

        if not validate_bday_format(bday):
            flash("❌ Дата должна быть в формате ДД.ММ (например, 15.03)", 'error')
            return redirect(url_for('index'))

        conn = get_db_connection()
        try:
            conn.execute(
                "UPDATE birthdays SET full_name=?, pos=?, dep=?, bday=? WHERE id=?",
                (full_name, pos, dep, bday, id)
            )
            conn.commit()
            flash(f"✅ Запись «{full_name}» обновлена!")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}", 'error')

    return redirect(url_for('index'))

@app.route('/delete_birthday/<int:id>')
def delete_birthday(id):
    """Удаление записи о дне рождения"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    conn = get_db_connection()
    try:
        conn.execute("DELETE FROM birthdays WHERE id = ?", (id,))
        conn.commit()
        flash("🗑️ Запись удалена из списка дней рождения")
    finally:
        conn.close()

    return redirect(url_for('index'))

# --- EVENTS CRUD ---
def parse_event_dt_input(dt_raw):
    """Парсинг datetime-local (YYYY-MM-DDTHH:MM) -> datetime или None"""
    if not dt_raw:
        return None
    try:
        return datetime.strptime(dt_raw.strip(), '%Y-%m-%dT%H:%M')
    except ValueError:
        return None

def event_is_sent_flag(dt_obj):
    """Событие в прошлом считаем отправленным, в будущем — в очереди"""
    return 0 if dt_obj > datetime.now() else 1

@app.route('/add_event', methods=['POST'])
def add_event():
    """Добавление значимого события вручную"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    try:
        event_name = request.form.get('event_name', '').strip()
        reminder_text = request.form.get('reminder_text', '').strip()
        dt_obj = parse_event_dt_input(request.form.get('dt', ''))

        if not event_name:
            flash("❌ Укажите название события!", 'error')
            return redirect(url_for('index'))

        if not dt_obj:
            flash("❌ Укажите корректные дату и время события!", 'error')
            return redirect(url_for('index'))

        dt_final = dt_obj.strftime('%d.%m.%Y %H:%M:%S')
        is_sent = event_is_sent_flag(dt_obj)

        conn = get_db_connection()
        try:
            conn.execute(
                "INSERT INTO events (event_name, reminder_text, dt, is_sent) VALUES (?,?,?,?)",
                (event_name, reminder_text, dt_final, is_sent)
            )
            conn.commit()
            flash(f"✅ Событие «{event_name}» добавлено!")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}", 'error')

    return redirect(url_for('index'))

@app.route('/edit_event/<int:id>', methods=['POST'])
def edit_event(id):
    """Редактирование значимого события"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    try:
        event_name = request.form.get('event_name', '').strip()
        reminder_text = request.form.get('reminder_text', '').strip()
        dt_obj = parse_event_dt_input(request.form.get('dt', ''))

        if not event_name:
            flash("❌ Укажите название события!", 'error')
            return redirect(url_for('index'))

        if not dt_obj:
            flash("❌ Укажите корректные дату и время события!", 'error')
            return redirect(url_for('index'))

        dt_final = dt_obj.strftime('%d.%m.%Y %H:%M:%S')
        is_sent = event_is_sent_flag(dt_obj)

        conn = get_db_connection()
        try:
            conn.execute(
                "UPDATE events SET event_name=?, reminder_text=?, dt=?, is_sent=? WHERE id=?",
                (event_name, reminder_text, dt_final, is_sent, id)
            )
            conn.commit()
            flash(f"✅ Событие «{event_name}» обновлено!")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}", 'error')

    return redirect(url_for('index'))

@app.route('/delete_event/<int:id>')
def delete_event(id):
    """Удаление значимого события"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    conn = get_db_connection()
    try:
        conn.execute("DELETE FROM events WHERE id = ?", (id,))
        conn.commit()
        flash("🗑️ Событие удалено из списка")
    finally:
        conn.close()

    return redirect(url_for('index'))

@app.route('/upload_zs', methods=['POST'])
def upload_zs():
    if not session.get('logged_in'):
        return redirect(url_for('login'))
    
    file = request.files.get('file')
    if not file:
        flash("Файл не выбран!")
        return redirect(url_for('index'))
    
    try:
        df = read_data_file(file)
        if len(df.columns) < 3:
            flash("Ошибка: файл должен содержать минимум 3 столбца")
            return redirect(url_for('index'))
        
        conn = get_db_connection()
        try:
            conn.execute("DELETE FROM events")
            count = 0
            for _, row in df.iterrows():
                event_name = str(row.iloc[0]).strip() if pd.notna(row.iloc[0]) else ""
                reminder_text = str(row.iloc[1]).strip() if pd.notna(row.iloc[1]) else ""
                dt = normalize_event_datetime(row.iloc[2])
                if event_name and dt:
                    conn.execute(
                        "INSERT INTO events (event_name, reminder_text, dt, is_sent) VALUES (?,?,?,0)",
                        (event_name, reminder_text, dt)
                    )
                    count += 1
            conn.commit()
            flash(f"✅ Список событий обновлен! Загружено: {count}")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}")
    
    return redirect(url_for('index'))

@app.route('/add_custom', methods=['POST'])
def add_custom():
    if not session.get('logged_in'):
        return redirect(url_for('login'))
    
    try:
        text = request.form.get('text', '').strip()
        dt_raw = request.form.get('dt', '')
        period = request.form.get('period', 'once')
        days = request.form.getlist('days')
        
        if not text:
            flash("Текст сообщения не может быть пустым!")
            return redirect(url_for('index'))
        
        if not dt_raw:
            flash("Дата и время не указаны!")
            return redirect(url_for('index'))
        
        dt_final = datetime.strptime(dt_raw, '%Y-%m-%dT%H:%M').strftime('%d.%m.%Y %H:%M')
        
        conn = get_db_connection()
        try:
            conn.execute(
                "INSERT INTO custom_tasks (text, dt, period, weekdays, last_sent) VALUES (?,?,?,?,?)",
                (text, dt_final, period, ",".join(days) if days else "", None)
            )
            conn.commit()
            flash("✅ Задача добавлена!")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}")
    
    return redirect(url_for('index'))

@app.route('/delete_custom/<int:id>')
def delete_custom(id):
    if not session.get('logged_in'):
        return redirect(url_for('login'))
    
    conn = get_db_connection()
    try:
        conn.execute("DELETE FROM custom_tasks WHERE id = ?", (id,))
        conn.commit()
        flash("Задача удалена!")
    finally:
        conn.close()
    
    return redirect(url_for('index'))

@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        password = request.form.get('password', '')
        if ADMIN_PASSWORD and hmac.compare_digest(password.encode(), ADMIN_PASSWORD.encode()):
            session.clear()
            session.permanent = True            # cookie живёт LOGIN_DAYS дней, а не до закрытия браузера
            session['logged_in'] = True
            session['pwh'] = _password_hash()
            return redirect(url_for('index'))
        else:
            return '''<html><body style="text-align:center;padding-top:100px;">
                <h2>Вход</h2>
                <p style="color:red;">Неверный пароль!</p>
                <form method="post"><input type="password" name="password"><button>Вход</button></form>
            </body></html>'''
    
    return '''<html><body style="text-align:center;padding-top:100px;">
        <h2>🔐 Вход</h2>
        <form method="post">
            <input type="password" name="password" placeholder="Введите пароль" style="padding:10px;"><br><br>
            <button style="padding:10px 20px;">Вход</button>
        </form>
    </body></html>'''

@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('login'))

@app.route('/download_template/<t_type>')
def download_template(t_type):
    if not session.get('logged_in'):
        return redirect(url_for('login'))
    
    output = io.BytesIO()
    
    if t_type == 'dr':
        df = pd.DataFrame(columns=['Фамилия Имя', 'Должность', 'Подразделение', 'День Месяц Рождения'])
        example = pd.DataFrame([['Иванов Иван', 'Менеджер', 'Отдел продаж', '15.03']], 
                               columns=['Фамилия Имя', 'Должность', 'Подразделение', 'День Месяц Рождения'])
        df = pd.concat([df, example], ignore_index=True)
    else:
        df = pd.DataFrame(columns=['Событие', 'Напоминание', 'Дата и время'])
        example = pd.DataFrame([['Встреча с клиентом', 'Совещание в переговорной', '25.12.2024 14:30']], 
                               columns=['Событие', 'Напоминание', 'Дата и время'])
        df = pd.concat([df, example], ignore_index=True)
    
    with pd.ExcelWriter(output, engine='openpyxl') as writer:
        df.to_excel(writer, index=False, sheet_name='Лист1')
    
    output.seek(0)
    return send_file(output, as_attachment=True, download_name=f"{t_type}_template.xlsx")


# --- AI TASKS ROUTES ---
@app.route('/ai_tasks')
def ai_tasks():
    """Страница управления ИИ-задачами"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    conn = get_db_connection()
    try:
        tasks = conn.execute("SELECT * FROM ai_tasks ORDER BY id DESC").fetchall()
    finally:
        conn.close()

    ai_enabled = ai_client is not None
    return render_template('ai_tasks.html', tasks=tasks, ai_enabled=ai_enabled, 
                          get_period_display=get_period_display, get_weekday_name=get_weekday_name)

@app.route('/add_ai_task', methods=['POST'])
def add_ai_task():
    """Добавление ИИ-задачи"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    if not ai_client:
        flash("ИИ не настроен! Добавьте VSEGPT_API_KEY")
        return redirect(url_for('ai_tasks'))

    try:
        name = request.form.get('name', '').strip()
        prompt_template = request.form.get('prompt_template', '').strip()
        context = request.form.get('context', '').strip()
        schedule_time = request.form.get('schedule_time', '')  # HH:MM
        schedule_date = request.form.get('schedule_date', '')   # YYYY-MM-DD для разовых
        period = request.form.get('period', 'daily')
        weekdays = request.form.getlist('weekdays')  # Для period='weekdays'
        month_day = request.form.get('month_day', '')  # Для period='monthly'

        if not name or not prompt_template or not schedule_time:
            flash("Заполните все обязательные поля!")
            return redirect(url_for('ai_tasks'))

        # Для разовых задач дата обязательна
        if period == 'once' and not schedule_date:
            flash("Для разовой задачи укажите дату!")
            return redirect(url_for('ai_tasks'))

        conn = get_db_connection()
        try:
            conn.execute(
                """INSERT INTO ai_tasks (name, prompt_template, context, schedule_time, schedule_date, 
                   period, weekdays, month_day, is_active) 
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)""",
                (name, prompt_template, context, schedule_time, schedule_date or None, 
                 period, ",".join(weekdays) if weekdays else None, month_day or None)
            )
            conn.commit()
            flash(f"✅ ИИ-задача '{name}' добавлена!")
        finally:
            conn.close()
    except Exception as e:
        flash(f"❌ Ошибка: {str(e)}")

    return redirect(url_for('ai_tasks'))

@app.route('/edit_ai_task/<int:id>', methods=['GET', 'POST'])
def edit_ai_task(id):
    """Редактирование ИИ-задачи"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    conn = get_db_connection()
    
    if request.method == 'POST':
        if not ai_client:
            flash("ИИ не настроен!")
            return redirect(url_for('ai_tasks'))

        try:
            name = request.form.get('name', '').strip()
            prompt_template = request.form.get('prompt_template', '').strip()
            context = request.form.get('context', '').strip()
            schedule_time = request.form.get('schedule_time', '')
            schedule_date = request.form.get('schedule_date', '')
            period = request.form.get('period', 'daily')
            weekdays = request.form.getlist('weekdays')
            month_day = request.form.get('month_day', '')

            if not name or not prompt_template or not schedule_time:
                flash("Заполните все обязательные поля!")
                return redirect(url_for('edit_ai_task', id=id))

            if period == 'once' and not schedule_date:
                flash("Для разовой задачи укажите дату!")
                return redirect(url_for('edit_ai_task', id=id))

            conn.execute(
                """UPDATE ai_tasks SET name=?, prompt_template=?, context=?, schedule_time=?, 
                   schedule_date=?, period=?, weekdays=?, month_day=?, last_sent=NULL 
                   WHERE id=?""",
                (name, prompt_template, context, schedule_time, schedule_date or None,
                 period, ",".join(weekdays) if weekdays else None, month_day or None, id)
            )
            conn.commit()
            flash(f"✅ ИИ-задача '{name}' обновлена!")
            return redirect(url_for('ai_tasks'))
        except Exception as e:
            flash(f"❌ Ошибка: {str(e)}")
            return redirect(url_for('ai_tasks'))
        finally:
            conn.close()
    
    # GET - показываем форму редактирования
    try:
        task = conn.execute("SELECT * FROM ai_tasks WHERE id = ?", (id,)).fetchone()
        if not task:
            flash("Задача не найдена!")
            return redirect(url_for('ai_tasks'))
    finally:
        conn.close()

    return render_template('edit_ai_task.html', task=task, get_weekday_name=get_weekday_name)

@app.route('/toggle_ai_task/<int:id>')
def toggle_ai_task(id):
    """Включение/выключение ИИ-задачи"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    conn = get_db_connection()
    try:
        task = conn.execute("SELECT * FROM ai_tasks WHERE id = ?", (id,)).fetchone()
        if task:
            new_status = 0 if task['is_active'] else 1
            conn.execute("UPDATE ai_tasks SET is_active = ? WHERE id = ?", (new_status, id))
            conn.commit()
            status_text = "включена" if new_status else "выключена"
            flash(f"Задача {status_text}")
    finally:
        conn.close()

    return redirect(url_for('ai_tasks'))

@app.route('/delete_ai_task/<int:id>')
def delete_ai_task(id):
    """Удаление ИИ-задачи"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    conn = get_db_connection()
    try:
        conn.execute("DELETE FROM ai_tasks WHERE id = ?", (id,))
        conn.commit()
        flash("Задача удалена")
    finally:
        conn.close()

    return redirect(url_for('ai_tasks'))

@app.route('/test_ai_task/<int:id>')
def test_ai_task(id):
    """Тестовая генерация сообщения для ИИ-задачи"""
    if not session.get('logged_in'):
        return redirect(url_for('login'))

    if not ai_client:
        flash("ИИ не настроен! Добавьте VSEGPT_API_KEY")
        return redirect(url_for('ai_tasks'))

    conn = get_db_connection()
    try:
        task = conn.execute("SELECT * FROM ai_tasks WHERE id = ?", (id,)).fetchone()
        if task:
            message = generate_ai_message(task['prompt_template'], task['context'])
            if message:
                # Отправляем только сгенерированное сообщение, без заголовка
                send_msg_threadsafe(message)
                flash("Тестовое сообщение отправлено!")
            else:
                flash("Ошибка генерации сообщения")
    finally:
        conn.close()

    return redirect(url_for('ai_tasks'))

# --- INIT ---
init_db()
scheduler = BackgroundScheduler(timezone=MSK)
scheduler.add_job(check_and_send, 'interval', seconds=30, max_instances=1)
scheduler.start()

if __name__ == "__main__":
    app.run(host='0.0.0.0', port=80, debug=False)

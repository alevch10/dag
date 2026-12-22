"""Airflow 3. Переменные читаются только в задачах. См. docs/zammad_ai/refinement.md."""

from datetime import timedelta
import re

import pendulum
from airflow.sdk import DAG, Param, Variable, get_current_context, task

DEFAULT_ARGS = {
    "owner": "levchenko-an",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}
START = pendulum.datetime(2026, 12, 1, tz="Europe/Moscow")


def _var(name, default):
    return Variable.get(name, default=default)


def _flag(name, default="false"):
    return _var(name, default).strip().lower() in ("1", "true", "yes", "on")


def _delay(nightly=False):
    name = "ZAMMADAI_NIGHT_DELAY" if nightly else "ZAMMADAI_DAY_DELAY"
    return float(_var(name, _var("OLLAMA_DELAY", "15")))


def _preview():
    return _flag("ZAMMADAI_REFINEMENT_DRY_RUN", _var("ZAMMADAI_DRY_RUN", "true"))


def _stop_at():
    value = _var("ZAMMADAI_NIGHT_STOP_AT", "07:30")
    if not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", value) or value <= "01:00":
        raise ValueError("ZAMMADAI_NIGHT_STOP_AT должен быть в диапазоне 01:01–23:59")
    return value


def _api(path, payload=None, timeout=120):
    import requests

    url = _var("dwh_helper_url", "http://localhost:8000").rstrip("/")
    token = _var("BEARER", "").strip()
    token = re.sub(r"^Bearer\s+", "", token, flags=re.IGNORECASE).strip()
    if not token or not token.isascii() or any(ch.isspace() for ch in token):
        raise ValueError(
            "Проверьте BEARER в Airflow, нужен один токен для dwh-helper"
        )

    response = requests.request(
        "GET" if payload is None else "POST",
        url + path,
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
        timeout=(10, timeout),
    )
    if response.status_code == 401:
        raise RuntimeError(
            "HTTP 401. Проверьте срок действия токена Яндекс ID в Airflow Variable BEARER "
            "и адрес dwh_helper_url."
        )
    if response.status_code == 403:
        raise RuntimeError(
            "HTTP 403. Проверьте права записи пользователя BEARER в AUTH_WRITE_ACCESS."
        )
    response.raise_for_status()
    return response.json()


@task
def hourly(stage):
    if stage == "extract":
        data = {}
    elif stage == "process":
        data = {
            "limit": int(_var("ZAMMADAI_BATCH_LIMIT", "0")),
            "dry_run": _flag("ZAMMADAI_DRY_RUN", "true"),
            "llm_delay": _delay(),
            "concurrency": int(_var("OLLAMA_CONCURRENCY", "1")),
        }
        subjects = _var("ZAMMADAI_IGNORE_SUBJECTS", None)
        if subjects is not None:
            data["ignore_subjects"] = subjects
    elif stage == "sync-zammad":
        data = {
            "limit": int(_var("ZAMMADAI_SYNC_LIMIT", "1000")) or 1000,
            "enabled": _flag("ZAMMADAI_WRITE_ENABLED"),
        }
    else:
        data = {
            "alerts_enabled": _flag("BITRIX_ALERTS_ENABLED"),
            "bitrix_base_url": _var("BITRIX_BASE_URL", "https://tasks.avaclinic.ru"),
            "bitrix_token": _var("BITRIX_TOKEN", ""),
            "bitrix_chat_id": _var("BITRIX_CHAT_ID", ""),
            "send_test": _flag("BITRIX_SEND_TEST_ALERT"),
        }
    result = _api("/zammad-ai/" + stage, data, timeout=86400)
    print(stage, {k: v for k, v in result.items() if isinstance(v, (int, bool))})


with DAG(
    dag_id="zammad_ai_pipeline",
    schedule="0 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["zammad", "ai", "dwh"],
) as dag:
    extract = hourly.override(task_id="extract_incremental")("extract")
    process = hourly.override(task_id="process_tickets")("process")
    sync_zammad = hourly.override(task_id="sync_to_zammad")("sync-zammad")
    monitor = hourly.override(task_id="monitor_alerts")("monitor")
    extract >> process >> sync_zammad >> monitor


def _mode():
    ctx = get_current_context()
    day = ctx["data_interval_end"].in_timezone("Europe/Moscow")
    if day.day == 1 and _flag("ZAMMADAI_MONTHLY_HISTORY"):
        return "history"
    return "audit" if day.weekday() == 5 else "refine"


@task
def start_analysis():
    ctx = get_current_context()
    pending = _api("/zammad-ai/taxonomy/history?nightly_pending=true&limit=1")
    if pending:
        # Старые API могут проигнорировать фильтр. Не возобновляем чужой запуск.
        job = pending[0]
        if not (job.get("request_key") or "").startswith("airflow:nightly:"):
            raise RuntimeError("Проверьте версию API детализации")
        run_id = job["id"]
        _api(f"/zammad-ai/taxonomy/runs/{run_id}/resume?recover_only=true", {})
        return run_id
    data = {
        "mode": _mode(),
        "concurrency": int(_var("ZAMMADAI_REFINEMENT_CONCURRENCY", "2")),
        "batch_size": int(_var("ZAMMADAI_REFINEMENT_BATCH_SIZE", "12")),
        "request_key": "airflow:nightly:" + ctx["run_id"],
        "dry_run": _preview(),
        "llm_delay": _delay(nightly=True),
        "stop_at": _stop_at(),
    }
    topic_limit = int(_var("ZAMMADAI_NIGHTLY_TOPICS", "0"))
    if topic_limit > 0:
        data.update(
            mode="topics",
            topic_limit=topic_limit,
            revisit_days=int(_var("ZAMMADAI_TOPIC_REVISIT_DAYS", "7")),
            weekly_limit=int(_var("ZAMMADAI_TOPIC_WEEKLY_LIMIT", "10")),
            concurrency=1,
        )
    return _api("/zammad-ai/taxonomy/refine", data, timeout=600)["id"]


@task.sensor(poke_interval=120, timeout=7 * 86400, mode="reschedule")
def wait_analysis(run_id):
    path = f"/zammad-ai/taxonomy/runs/{run_id}"
    result = _api(path)
    state = result["status"]
    print(run_id, state, result["processed"], "/", result["total"])
    if state in ("failed", "rolled_back"):
        raise RuntimeError(f"Детализация #{run_id}: {state}")
    if state in ("running", "queued"):
        _api(path + "/resume?recover_only=true", {})
    return state in ("done", "window_paused", "paused")


@task
def weekly_faq():
    if not _flag("ZAMMADAI_KB_DRAFTS", "true") or _preview():
        return
    stats = _api(
        "/kb/update-docs",
        {
            "only_missing": True,
            "min_tickets": 10,
            "llm_delay": _delay(nightly=True),
            "stop_at": _stop_at(),
        },
        timeout=86400,
    )
    print(
        "Создано черновиков",
        stats["created"],
        "Окно закрыто",
        stats.get("window_closed"),
    )
    if stats["errors"]:
        raise RuntimeError("Не все черновики FAQ созданы")


def _summary(job):
    report = job.get("report") or {}
    state = {
        "done": "завершено",
        "window_paused": "продолжим следующей ночью",
        "paused": "ручная пауза",
        "failed": "ошибка",
    }.get(job["status"], job["status"])
    lines = [
        f"Zammad AI #{job['id']} · {job['options']['mode']} · {state}",
        f"Обработано {job['processed']} из {job['total']} обращений",
    ]
    if report:
        action = (
            "Изменено"
            if report.get("applied")
            else "Предложено изменить (пробный запуск)"
        )
        lines.append(f"{action} обращений — {report['tickets']}")
        names = report.get("created_names", [])
        changes = report.get("renames", [])
        lines.append(
            f"Новых тем — {report['created_subcategories']}, переименований — {len(changes)}"
        )
        lines.extend(f"+ {name}" for name in names[:8])
        lines.extend(f"{r['old_name']} → {r['name']}" for r in changes[:8])
    return "\n".join(lines)[:3500].replace("[", "(").replace("]", ")")


@task(retries=0)
def notify_nightly(run_id):
    if not run_id or not _flag("ZAMMADAI_NIGHTLY_BITRIX"):
        return
    import requests

    job = _api(f"/zammad-ai/taxonomy/runs/{run_id}")
    chat = _var("BITRIX_CHAT_ID", "")
    base = _var("BITRIX_BASE_URL", "https://tasks.avaclinic.ru").rstrip("/")
    token = _var("BITRIX_TOKEN", "").strip("/")
    if "/" not in token and chat.isdigit():
        token = chat + "/" + token
    if not re.fullmatch(r"[0-9]+/[a-zA-Z0-9_-]+", token) or not re.fullmatch(
        r"(chat)?[0-9]+", chat
    ):
        raise ValueError("Проверьте BITRIX_TOKEN (user_id/secret) и BITRIX_CHAT_ID")
    if chat.startswith("chat"):
        method, target = "im.message.add", {"DIALOG_ID": chat}
    else:
        method, target = "im.notify.system.add", {"USER_ID": int(chat)}
    try:
        response = requests.post(
            f"{base}/rest/{token}/{method}.json",
            json={**target, "MESSAGE": _summary(job)},
            timeout=30,
            allow_redirects=False,
        )
        delivered = response.status_code == 200 and bool(response.json().get("result"))
    except (requests.RequestException, ValueError, AttributeError):
        delivered = False
    if not delivered:
        raise RuntimeError("Bitrix не подтвердил доставку ночной сводки")


with DAG(
    dag_id="zammad_ai_weekly_faq",
    schedule="0 2 * * 0",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["zammad", "ai", "kb"],
) as faq_dag:
    weekly_faq()


with DAG(
    dag_id="zammad_ai_refinement",
    schedule="0 1 * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["zammad", "ai", "taxonomy"],
) as refinement_dag:
    analysis = start_analysis()
    wait_analysis(analysis) >> notify_nightly(analysis)


@task
def apply_preview():
    run_id = get_current_context()["params"]["run_id"]
    result = _api(f"/zammad-ai/taxonomy/runs/{run_id}/apply", {}, timeout=3600)
    report = result["report"]
    if not report.get("applied"):
        raise RuntimeError(f"Детализация #{run_id} не применена")
    print("Детализация", run_id, "применена, тикетов", report["tickets"])


with DAG(
    dag_id="zammad_ai_apply_preview",
    description="Вручную применить проверенный пробный запуск без повторного анализа LLM",
    schedule=None,
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["zammad", "ai", "taxonomy"],
    params={
        "run_id": Param(
            type="integer",
            minimum=1,
            title="ID пробного запуска",
            description="Числовой id завершённого dry_run из /zammad-ai/taxonomy/history. Записывает изменения в DWH.",
        ),
    },
) as apply_dag:
    apply_preview()

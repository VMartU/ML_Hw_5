# Задание 5 — Airflow DAG: уведомление о выводе новой модели в продакшен

## Кратко
Реализован DAG `ml_retrain_pipeline`, который:
1) обучает модель и сохраняет артефакты;
2) оценивает качество (accuracy) и принимает решение о деплое;
3) использует переменную окружения `MODEL_VERSION` для версии модели;
4) деплоит модель только при выполнении порога качества (`QUALITY_THRESHOLD`);
5) отправляет Telegram-уведомление только после успешного деплоя.

---

## Структура проекта
- `docker-compose.yaml` — локальный Airflow (webserver + scheduler) + Postgres
- `.env` — переменные окружения (MODEL_VERSION, метрики, Telegram)
- `dags/ml_retrain_pipeline.py` — DAG
- `artifacts/` — артефакты модели/метрик/деплоя (volume)
- `logs/` — логи Airflow

---

## Логика DAG (quality gate + уведомление)
Задачи:
- `train_model` — “обучение” и сохранение артефакта модели + метаданные
- `evaluate_model` — расчёт accuracy, сохранение метрик
- `branch_on_quality` — ветвление:
  - если `accuracy >= QUALITY_THRESHOLD` → `deploy_model` → `notify_success`
  - иначе → `skip_deploy` (деплой запрещён)
- `deploy_model` — создаёт маркер успешного деплоя
- `notify_success` — отправляет Telegram-уведомление (версия модели берётся из `MODEL_VERSION`)

Почему во втором прогоне Telegram не приходит:
- при `accuracy < QUALITY_THRESHOLD` выполняется ветка `skip_deploy`
- `deploy_model` и `notify_success` помечаются как `skipped`
- это соответствует требованию “не деплоить деградировавшую модель”.

---

## Переменные окружения (.env)
Обязательные:
- `MODEL_VERSION` — версия модели (например `v2.3.1`)
- `QUALITY_THRESHOLD` — порог качества (например `0.85`)
- `EVAL_ACCURACY` — значение accuracy для демонстрации ветвления

Для Telegram:
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`

---

## Запуск
Инициализация:
```
docker compose up airflow-init
```

Запуск Airflow:
```
docker compose up -d
```

UI:
- http://localhost:8081
- login/pass: admin/admin

---

## Проверка (как тестировали)
### 1) Прогон через UI (основной)
Сделаны два прогона:
- `EVAL_ACCURACY=0.90` → ветка `deploy_model → notify_success` (успешный деплой + Telegram)
- `EVAL_ACCURACY=0.70` → ветка `skip_deploy` (деплой запрещён)

### 2) Тест отдельных задач (CLI)
Пример:
```
docker compose exec airflow-webserver airflow tasks test ml_retrain_pipeline train_model 2025-01-02
docker compose exec airflow-webserver airflow tasks test ml_retrain_pipeline evaluate_model 2025-01-02
docker compose exec airflow-webserver airflow tasks test ml_retrain_pipeline deploy_model 2025-01-02
docker compose exec airflow-webserver airflow tasks test ml_retrain_pipeline notify_success 2025-01-02
```

Примечание: `airflow tasks test` запускает задачи изолированно, поэтому ветвление корректнее проверять через UI или через `airflow dags test`:
```
docker compose exec airflow-webserver airflow dags test ml_retrain_pipeline 2025-01-02
```

---

## Артефакты 
В `artifacts/ml_retrain_pipeline` создаются:
- `model_<MODEL_VERSION>.bin`
- `train_meta_<MODEL_VERSION>.json`
- `metrics_<MODEL_VERSION>.json`
- `DEPLOYED_<MODEL_VERSION>.txt` (только при успешном деплое)

Команда проверки:
```
docker compose exec airflow-webserver ls -la /opt/airflow/artifacts/ml_retrain_pipeline
```

---

## Скриншоты выполнения

### Успешный деплой и уведомление
![Успешный деплой](screenshots/dag_success.png)

### Деплой запрещён при плохой метрике
![Skip deploy](screenshots/dag_skip.png)

### Уведомление в Telegram
![Telegram notification](screenshots/telegram_notify.png)

### Артефакты после деплоя
![Artifacts](screenshots/artifacts_list.png)
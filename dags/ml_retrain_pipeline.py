import os
import json
import time
from datetime import datetime, timedelta

import requests

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule


MODEL_VERSION = os.getenv("MODEL_VERSION", "v1.0.0")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

QUALITY_THRESHOLD = float(os.getenv("QUALITY_THRESHOLD", "0.85"))

ARTIFACT_DIR = os.getenv("ARTIFACT_DIR", "/opt/airflow/artifacts/ml_retrain_pipeline")


def _ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def train_model(**context):
    _ensure_dir(ARTIFACT_DIR)

    model_path = os.path.join(ARTIFACT_DIR, f"model_{MODEL_VERSION}.bin")
    meta_path = os.path.join(ARTIFACT_DIR, f"train_meta_{MODEL_VERSION}.json")

    time.sleep(1)

    with open(model_path, "wb") as f:
        f.write(b"DUMMY_MODEL_BINARY")

    meta = {
        "model_version": MODEL_VERSION,
        "trained_at": datetime.utcnow().isoformat() + "Z",
        "artifact_path": model_path,
    }
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    context["ti"].xcom_push(key="model_path", value=model_path)
    context["ti"].xcom_push(key="train_meta_path", value=meta_path)

    print(f"[train_model] Model saved: {model_path}")
    print(f"[train_model] Meta saved: {meta_path}")


def evaluate_model(**context):
    _ensure_dir(ARTIFACT_DIR)

    accuracy = float(os.getenv("EVAL_ACCURACY", "0.90"))

    metrics_path = os.path.join(ARTIFACT_DIR, f"metrics_{MODEL_VERSION}.json")
    metrics = {
        "model_version": MODEL_VERSION,
        "accuracy": accuracy,
        "threshold": QUALITY_THRESHOLD,
        "evaluated_at": datetime.utcnow().isoformat() + "Z",
    }

    with open(metrics_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)

    context["ti"].xcom_push(key="accuracy", value=accuracy)
    context["ti"].xcom_push(key="metrics_path", value=metrics_path)

    print(f"[evaluate_model] accuracy={accuracy} threshold={QUALITY_THRESHOLD}")
    print(f"[evaluate_model] Metrics saved: {metrics_path}")


def branch_on_quality(**context):
    accuracy = context["ti"].xcom_pull(task_ids="evaluate_model", key="accuracy")
    if accuracy is None:
        raise ValueError("No accuracy found in XCom from evaluate_model")

    if float(accuracy) >= QUALITY_THRESHOLD:
        print("[branch_on_quality] Quality OK -> deploy_model")
        return "deploy_model"

    print("[branch_on_quality] Quality BAD -> skip_deploy")
    return "skip_deploy"


def deploy_model(**context):
    _ensure_dir(ARTIFACT_DIR)

    model_path = context["ti"].xcom_pull(task_ids="train_model", key="model_path")
    metrics_path = context["ti"].xcom_pull(task_ids="evaluate_model", key="metrics_path")
    accuracy = context["ti"].xcom_pull(task_ids="evaluate_model", key="accuracy")

    deploy_marker = os.path.join(ARTIFACT_DIR, f"DEPLOYED_{MODEL_VERSION}.txt")
    with open(deploy_marker, "w", encoding="utf-8") as f:
        f.write(
            "DEPLOYED\n"
            f"model_version={MODEL_VERSION}\n"
            f"model_path={model_path}\n"
            f"metrics_path={metrics_path}\n"
            f"accuracy={accuracy}\n"
            f"deployed_at={datetime.utcnow().isoformat()}Z\n"
        )

    print(f"[deploy_model] Deployed marker: {deploy_marker}")


def send_telegram_message(**context):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise ValueError("Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in .env")

    accuracy = context["ti"].xcom_pull(task_ids="evaluate_model", key="accuracy")

    message = (
        "Новая модель в продакшене!\n"
        f"Версия: {MODEL_VERSION}\n"
        f"Accuracy: {accuracy}\n"
        f"Порог: {QUALITY_THRESHOLD}"
    )

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    resp = requests.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": message}, timeout=15)
    resp.raise_for_status()

    print("[notify_success] Telegram message sent")


default_args = {
    "owner": "mlops",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ml_retrain_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["ml", "retrain", "notify"],
    description="Retraining pipeline with quality gate + production notify",
) as dag:

    start = EmptyOperator(task_id="start")

    train = PythonOperator(task_id="train_model", python_callable=train_model)
    evaluate = PythonOperator(task_id="evaluate_model", python_callable=evaluate_model)

    quality_gate = BranchPythonOperator(task_id="branch_on_quality", python_callable=branch_on_quality)

    deploy = PythonOperator(task_id="deploy_model", python_callable=deploy_model)
    skip = EmptyOperator(task_id="skip_deploy")

    notify = PythonOperator(
        task_id="notify_success",
        python_callable=send_telegram_message,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    start >> train >> evaluate >> quality_gate
    quality_gate >> deploy >> notify >> end
    quality_gate >> skip >> end

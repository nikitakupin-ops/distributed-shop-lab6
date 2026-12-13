
import os
import uuid
import json
import time
import threading
import logging

import boto3
import requests

from datetime import datetime, timezone
from flask import Flask, request, jsonify
from database import get_connection
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)

PRICE = 1000
WAREHOUSE_URL = os.getenv("WAREHOUSE_URL", "http://127.0.0.1:8081")
BANK_URL = os.getenv("BANK_URL", "http://127.0.0.1:8082")
TIMEOUT = 5

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
S3_BUCKET = os.getenv("S3_BUCKET")

DECISION_DELAY = max(0, int(os.getenv("DECISION_DELAY", "0")))
RETRY_INTERVAL = 5

_recovery_lock = threading.Lock()


def save_receipt(order):
    """Зберігає JSON-чек підтвердженого замовлення в Amazon S3."""

    if not S3_BUCKET:
        return {
            "receipt_url": None,
            "receipt_error": "Не задано S3_BUCKET у файлі .env"
        }

    receipt = {
        "order_id": order["order_id"],
        "tx_id": order["tx_id"],
        "user_id": order["user_id"],
        "product_id": order["product_id"],
        "quantity": order["quantity"],
        "total_amount": float(order["total_amount"]),
        "decision": "COMMIT",
        "status": "CONFIRMED",
        "created_at": datetime.now(timezone.utc).isoformat()
    }

    object_key = f"receipts/{order['order_id']}.json"

    try:
        s3 = boto3.client("s3", region_name=AWS_REGION)
        s3.put_object(
            Bucket=S3_BUCKET,
            Key=object_key,
            Body=json.dumps(
                receipt, ensure_ascii=False, indent=4
            ).encode("utf-8"),
            ContentType="application/json"
        )

        return {
            "receipt_url": f"s3://{S3_BUCKET}/{object_key}",
            "receipt_error": None
        }

    except Exception as error:
        app.logger.exception("Помилка збереження чека в Amazon S3")
        return {
            "receipt_url": None,
            "receipt_error": str(error)
        }


def update_participant_status(tx_id, participant, status):
    conn = get_connection()
    cursor = conn.cursor()

    try:
        cursor.execute(
            f"UPDATE tx_log SET {participant}_status = %s WHERE tx_id = %s",
            (status, tx_id)
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def prepare_participant(service_url, tx_id, payload):
    try:
        response = requests.post(
            f"{service_url}/tx/{tx_id}/prepare",
            json=payload,
            timeout=TIMEOUT
        )

        try:
            result = response.json()
        except ValueError:
            result = {}

        vote = result.get("vote", "NO") if response.ok else "NO"
        status = result.get(
            "status",
            "PREPARED" if vote == "YES" else "REJECTED"
        )

        return {
            "vote": vote,
            "status": status,
            "error": None if response.ok else
                f"HTTP {response.status_code}: {result}"
        }

    except requests.RequestException as error:
        return {
            "vote": "NO",
            "status": "ERROR",
            "error": str(error)
        }


def save_decision(tx_id, decision, message=None):
    conn = get_connection()
    cursor = conn.cursor()

    try:
        conn.start_transaction()

        cursor.execute(
            """
            UPDATE tx_log
            SET decision = %s, status = %s, error_message = %s
            WHERE tx_id = %s AND decision IS NULL
            """,
            (
                decision,
                "COMMIT_DECIDED" if decision == "COMMIT"
                else "ABORT_DECIDED",
                message,
                tx_id
            )
        )

        cursor.execute(
            """
            UPDATE orders
            SET status = %s, error_message = %s
            WHERE tx_id = %s
            """,
            (
                "PROCESSING" if decision == "COMMIT" else "REJECTED",
                message,
                tx_id
            )
        )

        conn.commit()

    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def update_final_status(tx_id, decision):
    conn = get_connection()
    cursor = conn.cursor()

    try:
        conn.start_transaction()

        cursor.execute(
            """
            UPDATE tx_log
            SET status = %s, finished_at = CURRENT_TIMESTAMP
            WHERE tx_id = %s
            """,
            (
                "COMMITTED" if decision == "COMMIT" else "ABORTED",
                tx_id
            )
        )

        cursor.execute(
            """
            UPDATE orders SET status = %s WHERE tx_id = %s
            """,
            (
                "CONFIRMED" if decision == "COMMIT" else "REJECTED",
                tx_id
            )
        )

        conn.commit()

    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def deliver_decision(tx_id, decision):
    endpoint = "commit" if decision == "COMMIT" else "abort"

    participants = [
        ("warehouse", WAREHOUSE_URL),
        ("bank", BANK_URL)
    ]

    errors = []

    for participant, service_url in participants:
        try:
            response = requests.post(
                f"{service_url}/tx/{tx_id}/{endpoint}",
                timeout=TIMEOUT
            )

            result = response.json()
            response.raise_for_status()

            participant_status = result.get(
                "status",
                "COMMITTED" if decision == "COMMIT" else "ABORTED"
            )

            if decision == "COMMIT" and participant_status != "COMMITTED":
                raise RuntimeError(
                    f"Учасник не підтвердив COMMIT: {participant_status}"
                )

            if decision == "ABORT" and participant_status not in (
                "ABORTED", "NOT_FOUND"
            ):
                raise RuntimeError(
                    f"Учасник не підтвердив ABORT: {participant_status}"
                )

            update_participant_status(
                tx_id, participant, participant_status
            )

        except Exception as error:
            errors.append(f"{participant}: {str(error)}")
            try:
                update_participant_status(tx_id, participant, "ERROR")
            except Exception:
                app.logger.exception(
                    "Не вдалося оновити стан учасника"
                )

    if errors:
        return False, errors

    update_final_status(tx_id, decision)
    return True, []


def get_order_for_receipt(tx_id):
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        cursor.execute(
            """
            SELECT order_id, tx_id, user_id, product_id,
                   quantity, total_amount
            FROM orders WHERE tx_id = %s
            """,
            (tx_id,)
        )
        return cursor.fetchone()
    finally:
        cursor.close()
        conn.close()


def retry_pending_decisions():
    """Повторно надсилає рішення учасникам, які були недоступні."""

    while True:
        time.sleep(RETRY_INTERVAL)

        if not _recovery_lock.acquire(blocking=False):
            continue

        try:
            conn = get_connection()
            cursor = conn.cursor(dictionary=True)

            try:
                cursor.execute(
                    """
                    SELECT tx_id, decision
                    FROM tx_log
                    WHERE decision IN ('COMMIT', 'ABORT')
                      AND status IN ('COMMIT_DECIDED', 'ABORT_DECIDED')
                    """
                )
                transactions = cursor.fetchall()
            finally:
                cursor.close()
                conn.close()

            for transaction in transactions:
                tx_id = transaction["tx_id"]
                decision = transaction["decision"]

                try:
                    delivered, errors = deliver_decision(
                        tx_id, decision
                    )

                    if delivered and decision == "COMMIT":
                        order = get_order_for_receipt(tx_id)
                        if order:
                            save_receipt(order)

                    if not delivered:
                        app.logger.warning(
                            "Рішення %s для %s ще не доставлено: %s",
                            decision, tx_id, errors
                        )

                except Exception:
                    app.logger.exception(
                        "Помилка повторної доставки рішення"
                    )

        except Exception:
            app.logger.exception("Помилка фонового відновлення")

        finally:
            _recovery_lock.release()


def recover_startup_transactions():
    """Скасовує транзакції без рішення, залишені після падіння Shop."""

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        cursor.execute(
            """
            SELECT tx_id
            FROM tx_log
            WHERE status = 'STARTED' AND decision IS NULL
            """
        )
        started = cursor.fetchall()
    finally:
        cursor.close()
        conn.close()

    for transaction in started:
        tx_id = transaction["tx_id"]

        try:
            save_decision(
                tx_id,
                "ABORT",
                "Автоматичне скасування після перезапуску координатора"
            )
            delivered, errors = deliver_decision(tx_id, "ABORT")

            app.logger.warning(
                "Відновлення STARTED %s: delivered=%s errors=%s",
                tx_id, delivered, errors
            )
        except Exception:
            app.logger.exception(
                "Помилка відновлення транзакції %s", tx_id
            )


def recover_pending_once():
    """Виконує ручне відновлення незавершених рішень."""

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        cursor.execute(
            """
            SELECT t.tx_id, t.decision
            FROM tx_log t
            WHERE t.decision IN ('COMMIT', 'ABORT')
              AND t.status IN ('COMMIT_DECIDED', 'ABORT_DECIDED')
            """
        )
        transactions = cursor.fetchall()
    finally:
        cursor.close()
        conn.close()

    results = []

    for transaction in transactions:
        tx_id = transaction["tx_id"]
        decision = transaction["decision"]

        delivered, errors = deliver_decision(tx_id, decision)

        result = {
            "tx_id": tx_id,
            "decision": decision,
            "delivered": delivered,
            "errors": errors
        }

        if delivered and decision == "COMMIT":
            order = get_order_for_receipt(tx_id)
            if order:
                result.update(save_receipt(order))

        results.append(result)

    return results


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "працює", "service": "shop"})


@app.route("/orders", methods=["POST"])
def create_order():
    data = request.get_json(silent=True) or {}

    user_id = data.get("user_id")
    product_id = data.get("product_id", "p1")

    try:
        quantity = int(data.get("quantity", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Некоректна кількість товару"}), 400

    if not user_id or quantity <= 0:
        return jsonify({
            "error": "Вкажіть користувача та коректну кількість"
        }), 400

    amount = PRICE * quantity
    order_id = str(uuid.uuid4())
    tx_id = str(uuid.uuid4())

    conn = get_connection()
    cursor = conn.cursor()

    try:
        conn.start_transaction()

        cursor.execute(
            """
            INSERT INTO orders
            (order_id, tx_id, user_id, product_id, quantity,
             total_amount, status)
            VALUES (%s, %s, %s, %s, %s, %s, 'PROCESSING')
            """,
            (
                order_id, tx_id, user_id, product_id,
                quantity, amount
            )
        )

        cursor.execute(
            """
            INSERT INTO tx_log
            (tx_id, order_id, status, started_at)
            VALUES (%s, %s, 'STARTED', CURRENT_TIMESTAMP)
            """,
            (tx_id, order_id)
        )

        conn.commit()

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка створення замовлення")
        return jsonify({
            "error": "Не вдалося створити замовлення"
        }), 500
    finally:
        cursor.close()
        conn.close()

    warehouse_result = prepare_participant(
        WAREHOUSE_URL,
        tx_id,
        {"product_id": product_id, "quantity": quantity}
    )

    bank_result = prepare_participant(
        BANK_URL,
        tx_id,
        {"user_id": user_id, "amount": amount}
    )

    warehouse_yes = warehouse_result["vote"] == "YES"
    bank_yes = bank_result["vote"] == "YES"

    update_participant_status(
        tx_id, "warehouse", warehouse_result["status"]
    )
    update_participant_status(
        tx_id, "bank", bank_result["status"]
    )

    decision = (
        "COMMIT" if warehouse_yes and bank_yes else "ABORT"
    )

    errors = []

    if warehouse_result["error"]:
        errors.append("Warehouse: " + warehouse_result["error"])

    if bank_result["error"]:
        errors.append("Bank: " + bank_result["error"])

    message = None if decision == "COMMIT" else (
        "; ".join(errors) if errors
        else "Один із учасників відхилив транзакцію"
    )

    if DECISION_DELAY > 0:
        time.sleep(DECISION_DELAY)

    save_decision(tx_id, decision, message)

    delivered, delivery_errors = deliver_decision(
        tx_id, decision
    )

    receipt_result = {
        "receipt_url": None,
        "receipt_error": None
    }

    if delivered and decision == "COMMIT":
        receipt_result = save_receipt({
            "order_id": order_id,
            "tx_id": tx_id,
            "user_id": user_id,
            "product_id": product_id,
            "quantity": quantity,
            "total_amount": amount
        })

    status = (
        "CONFIRMED" if delivered and decision == "COMMIT"
        else "REJECTED" if delivered
        else "DECISION_PENDING"
    )

    http_status = 201
    if decision == "ABORT":
        if bank_result["vote"] == "NO":
            http_status = 402
        elif warehouse_result["vote"] == "NO":
            http_status = 409
        else:
            http_status = 503
    elif not delivered:
        http_status = 202

    return jsonify({
        "order_id": order_id,
        "tx_id": tx_id,
        "decision": decision,
        "status": status,
        "warehouse_vote": warehouse_result["vote"],
        "bank_vote": bank_result["vote"],
        "warehouse_status": warehouse_result["status"],
        "bank_status": bank_result["status"],
        "errors": errors,
        "delivery_errors": delivery_errors,
        "receipt_url": receipt_result["receipt_url"],
        "receipt_error": receipt_result["receipt_error"]
    }), http_status


@app.route("/level1/orders", methods=["POST"])
def create_level1_order():
    data = request.get_json(silent=True) or {}

    user_id = data.get("user_id")
    product_id = data.get("product_id", "p1")

    try:
        quantity = int(data.get("quantity", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Некоректна кількість товару"}), 400

    if not user_id or quantity <= 0:
        return jsonify({"error": "Некоректні дані замовлення"}), 400

    amount = PRICE * quantity
    order_id = str(uuid.uuid4())
    tx_id = str(uuid.uuid4())

    conn = get_connection()
    cursor = conn.cursor()

    try:
        cursor.execute(
            """
            INSERT INTO orders
            (order_id, tx_id, user_id, product_id, quantity,
             total_amount, status)
            VALUES (%s, %s, %s, %s, %s, %s, 'PROCESSING')
            """,
            (order_id, tx_id, user_id, product_id,
             quantity, amount)
        )
        conn.commit()
    except Exception:
        conn.rollback()
        app.logger.exception("Помилка створення замовлення Level 1")
        return jsonify({"error": "Не вдалося створити замовлення"}), 500
    finally:
        cursor.close()
        conn.close()

    warehouse_ok = False
    bank_ok = False
    compensation_errors = []

    def update_order(status, error_message=None):
        connection = get_connection()
        db_cursor = connection.cursor()
        try:
            db_cursor.execute(
                """
                UPDATE orders
                SET status = %s, error_message = %s
                WHERE order_id = %s
                """,
                (status, error_message, order_id)
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            db_cursor.close()
            connection.close()

    def release_warehouse():
        try:
            response = requests.post(
                f"{WAREHOUSE_URL}/level1/release",
                json={"tx_id": tx_id},
                timeout=TIMEOUT
            )
            if response.status_code != 200:
                compensation_errors.append(
                    "Warehouse release: " + response.text[:200]
                )
        except Exception as error:
            compensation_errors.append(
                "Warehouse release: " + str(error)
            )

    def refund_bank():
        try:
            response = requests.post(
                f"{BANK_URL}/level1/refund",
                json={"tx_id": tx_id},
                timeout=TIMEOUT
            )
            if response.status_code != 200:
                compensation_errors.append(
                    "Bank refund: " + response.text[:200]
                )
        except Exception as error:
            compensation_errors.append(
                "Bank refund: " + str(error)
            )

    try:
        warehouse_response = requests.post(
            f"{WAREHOUSE_URL}/level1/reserve",
            json={
                "tx_id": tx_id,
                "product_id": product_id,
                "quantity": quantity
            },
            timeout=TIMEOUT
        )

        if warehouse_response.status_code != 200:
            update_order(
                "REJECTED",
                "Warehouse відхилив резервування"
            )
            return jsonify({
                "order_id": order_id,
                "tx_id": tx_id,
                "status": "REJECTED",
                "reason": "Недостатньо товару"
            }), 409

        warehouse_ok = True

        try:
            bank_response = requests.post(
                f"{BANK_URL}/level1/charge",
                json={
                    "tx_id": tx_id,
                    "user_id": user_id,
                    "amount": amount
                },
                timeout=TIMEOUT
            )
            bank_ok = bank_response.status_code == 200

        except requests.RequestException:
            bank_response = None

        if not bank_ok:
            # Перевіряємо, чи Bank встиг списати кошти.
            try:
                status_response = requests.get(
                    f"{BANK_URL}/level1/tx/{tx_id}",
                    timeout=TIMEOUT
                )
                if status_response.status_code == 200:
                    bank_status = status_response.json().get("status")
                    bank_ok = bank_status == "L1_CHARGED"
            except requests.RequestException:
                bank_status = "UNKNOWN"

        if not bank_ok:
            release_warehouse()
            update_order(
                "REJECTED",
                "Bank відхилив оплату або не підтвердив списання"
            )
            return jsonify({
                "order_id": order_id,
                "tx_id": tx_id,
                "status": "REJECTED",
                "reason": "Оплату не підтверджено",
                "compensation_errors": compensation_errors
            }), 402

        # Спочатку створюємо чек, потім остаточно підтверджуємо замовлення.
        order = {
            "order_id": order_id,
            "tx_id": tx_id,
            "user_id": user_id,
            "product_id": product_id,
            "quantity": quantity,
            "total_amount": amount
        }

        receipt_result = save_receipt(order)

        if receipt_result["receipt_error"]:
            raise RuntimeError(
                "Помилка створення чека: "
                + receipt_result["receipt_error"]
            )

        update_order("CONFIRMED")
        return jsonify({
            "order_id": order_id,
            "tx_id": tx_id,
            "status": "CONFIRMED",
            "decision": "SEQUENTIAL",
            "warehouse_status": "RESERVED",
            "bank_status": "CHARGED",
            "receipt_url": receipt_result["receipt_url"]
        }), 201

    except Exception as error:
        app.logger.exception("Помилка обробки замовлення Level 1")

        if bank_ok:
            refund_bank()

        if warehouse_ok:
            release_warehouse()

        try:
            update_order(
                "REJECTED",
                (str(error)[:300] + "; " +
                 "; ".join(compensation_errors))[:500]
            )
        except Exception:
            app.logger.exception("Не вдалося оновити статус замовлення")

        return jsonify({
            "order_id": order_id,
            "tx_id": tx_id,
            "status": "REJECTED",
            "error": str(error),
            "compensation_errors": compensation_errors
        }), 500


@app.route("/orders/<order_id>", methods=["GET"])
def get_order(order_id):
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        cursor.execute(
            """
            SELECT o.*, t.decision, t.warehouse_status, t.bank_status
            FROM orders o
            LEFT JOIN tx_log t ON o.tx_id = t.tx_id
            WHERE o.order_id = %s
            """,
            (order_id,)
        )

        row = cursor.fetchone()

        if not row:
            return jsonify({"error": "Замовлення не знайдено"}), 404

        return jsonify(row)
    finally:
        cursor.close()
        conn.close()


@app.route("/state", methods=["GET"])
def get_state():
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        cursor.execute(
            "SELECT * FROM orders ORDER BY created_at DESC"
        )
        orders = cursor.fetchall()

        cursor.execute(
            "SELECT * FROM tx_log ORDER BY created_at DESC"
        )
        transactions = cursor.fetchall()

        return jsonify({
            "orders": orders,
            "transactions": transactions
        })
    finally:
        cursor.close()
        conn.close()


@app.route("/admin/recover", methods=["POST"])
def recover():
    if not _recovery_lock.acquire(blocking=False):
        return jsonify({
            "error": "Відновлення вже виконується"
        }), 409

    try:
        results = recover_pending_once()
        return jsonify({"recovery": results})
    except Exception:
        app.logger.exception("Помилка ручного відновлення")
        return jsonify({"error": "Помилка відновлення"}), 500
    finally:
        _recovery_lock.release()


@app.route("/admin/reset", methods=["POST"])
def reset():
    return jsonify({
        "message": "Для скидання тестових даних використовуйте окремий SQL-скрипт."
    }), 501


if __name__ == "__main__":
    try:
        recover_startup_transactions()
    except Exception:
        app.logger.exception(
            "Не вдалося виконати відновлення під час запуску"
        )

    retry_thread = threading.Thread(
        target=retry_pending_decisions,
        daemon=True
    )
    retry_thread.start()

    app.run(host="0.0.0.0", port=8080, debug=False)


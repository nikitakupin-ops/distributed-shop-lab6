
import os
import uuid
import requests

from flask import Flask, request, jsonify
from database import get_connection
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)

PRICE = 1000
WAREHOUSE_URL = os.getenv("WAREHOUSE_URL", "http://127.0.0.1:8081")
BANK_URL = os.getenv("BANK_URL", "http://127.0.0.1:8082")
TIMEOUT = 5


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
        status = result.get("status", "PREPARED" if vote == "YES" else "REJECTED")

        return {
            "vote": vote,
            "status": status,
            "error": None if response.ok else f"HTTP {response.status_code}: {result}"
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
            SET decision = %s,
                status = %s,
                error_message = %s
            WHERE tx_id = %s
            """,
            (
                decision,
                "COMMIT_DECIDED" if decision == "COMMIT" else "ABORT_DECIDED",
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

        final_status = "COMMITTED" if decision == "COMMIT" else "ABORTED"

        cursor.execute(
            """
            UPDATE tx_log
            SET status = %s, finished_at = CURRENT_TIMESTAMP
            WHERE tx_id = %s
            """,
            (final_status, tx_id)
        )

        cursor.execute(
            """
            UPDATE orders
            SET status = %s
            WHERE tx_id = %s
            """,
            ("CONFIRMED" if decision == "COMMIT" else "REJECTED", tx_id)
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

            try:
                result = response.json()
            except ValueError:
                result = {}

            response.raise_for_status()

            participant_status = result.get(
                "status",
                "COMMITTED" if decision == "COMMIT" else "ABORTED"
            )

            update_participant_status(
                tx_id, participant, participant_status
            )

        except (requests.RequestException, Exception) as error:
            errors.append(f"{participant}: {str(error)}")
            update_participant_status(tx_id, participant, "ERROR")

    if errors:
        return False, errors

    update_final_status(tx_id, decision)
    return True, []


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
        return jsonify({"error": "Вкажіть користувача та коректну кількість"}), 400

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
            (order_id, tx_id, user_id, product_id, quantity, total_amount, status)
            VALUES (%s, %s, %s, %s, %s, %s, 'PROCESSING')
            """,
            (order_id, tx_id, user_id, product_id, quantity, amount)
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
        return jsonify({"error": "Не вдалося створити замовлення"}), 500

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

    decision = "COMMIT" if warehouse_yes and bank_yes else "ABORT"

    errors = []
    if warehouse_result["error"]:
        errors.append("Warehouse: " + warehouse_result["error"])
    if bank_result["error"]:
        errors.append("Bank: " + bank_result["error"])

    message = None if decision == "COMMIT" else (
        "; ".join(errors) if errors
        else "Один із учасників відхилив транзакцію"
    )

    save_decision(tx_id, decision, message)

    delivered, delivery_errors = deliver_decision(tx_id, decision)

    return jsonify({
        "order_id": order_id,
        "tx_id": tx_id,
        "decision": decision,
        "status": (
            "CONFIRMED" if delivered and decision == "COMMIT"
            else "REJECTED" if delivered
            else "DECISION_PENDING"
        ),
        "warehouse_vote": warehouse_result["vote"],
        "bank_vote": bank_result["vote"],
        "warehouse_status": warehouse_result["status"],
        "bank_status": bank_result["status"],
        "errors": errors,
        "delivery_errors": delivery_errors
    }), 201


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
        cursor.execute("SELECT * FROM orders ORDER BY created_at DESC")
        orders = cursor.fetchall()

        cursor.execute("SELECT * FROM tx_log ORDER BY created_at DESC")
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

    results = []

    for transaction in transactions:
        tx_id = transaction["tx_id"]
        decision = transaction["decision"]

        delivered, errors = deliver_decision(tx_id, decision)

        results.append({
            "tx_id": tx_id,
            "decision": decision,
            "delivered": delivered,
            "errors": errors
        })

    return jsonify({"recovery": results})


@app.route("/admin/reset", methods=["POST"])
def reset():
    return jsonify({
        "message": "Для скидання тестових даних використовуйте окремий SQL-скрипт."
    }), 501


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=False)


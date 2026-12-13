
from flask import Flask, request, jsonify
from database import get_connection

app = Flask(__name__)

PRICE = 1000


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "працює", "service": "bank"})


@app.route("/tx/<tx_id>/prepare", methods=["POST"])
def prepare(tx_id):
    data = request.get_json(silent=True) or {}
    user_id = data.get("user_id")
    amount = float(data.get("amount", PRICE))

    if not user_id or amount <= 0:
        return jsonify({"vote": "NO", "message": "Некоректні дані"}), 400

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        conn.start_transaction()

        cursor.execute(
            "SELECT * FROM bank_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        existing = cursor.fetchone()

        if existing:
            conn.commit()
            if existing["status"] in ("PREPARED", "COMMITTED"):
                return jsonify({"vote": "YES", "status": existing["status"]})
            return jsonify({"vote": "NO", "status": existing["status"]})

        cursor.execute(
            """
            UPDATE accounts
            SET balance = balance - %s
            WHERE user_id = %s AND balance >= %s
            """,
            (amount, user_id, amount)
        )

        if cursor.rowcount != 1:
            cursor.execute(
                """
                INSERT INTO bank_transactions
                (tx_id, user_id, amount, status)
                VALUES (%s, %s, %s, 'REJECTED')
                """,
                (tx_id, user_id, amount)
            )
            conn.commit()
            return jsonify({"vote": "NO", "message": "Недостатньо коштів"})

        cursor.execute(
            """
            INSERT INTO bank_transactions
            (tx_id, user_id, amount, status)
            VALUES (%s, %s, %s, 'PREPARED')
            """,
            (tx_id, user_id, amount)
        )

        conn.commit()
        return jsonify({"vote": "YES", "status": "PREPARED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка підготовки банківської транзакції")
        return jsonify({"vote": "NO", "message": "Помилка банку"}), 500

    finally:
        cursor.close()
        conn.close()


@app.route("/tx/<tx_id>/commit", methods=["POST"])
def commit(tx_id):
    conn = get_connection()
    cursor = conn.cursor()

    try:
        conn.start_transaction()

        cursor.execute(
            "SELECT status FROM bank_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            conn.rollback()
            return jsonify({"status": "NOT_FOUND"}), 404

        if row[0] == "PREPARED":
            cursor.execute(
                "UPDATE bank_transactions SET status = 'COMMITTED' WHERE tx_id = %s",
                (tx_id,)
            )
        elif row[0] != "COMMITTED":
            conn.rollback()
            return jsonify({"status": row[0]}), 409

        conn.commit()
        return jsonify({"status": "COMMITTED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка підтвердження банківської транзакції")
        return jsonify({"error": "Помилка COMMIT"}), 500

    finally:
        cursor.close()
        conn.close()


@app.route("/tx/<tx_id>/abort", methods=["POST"])
def abort(tx_id):
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        conn.start_transaction()

        cursor.execute(
            "SELECT * FROM bank_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            conn.commit()
            return jsonify({"status": "NOT_FOUND"})

        if row["status"] == "PREPARED":
            cursor.execute(
                """
                UPDATE accounts
                SET balance = balance + %s
                WHERE user_id = %s
                """,
                (row["amount"], row["user_id"])
            )
            cursor.execute(
                "UPDATE bank_transactions SET status = 'ABORTED' WHERE tx_id = %s",
                (tx_id,)
            )

        conn.commit()
        return jsonify({"status": "ABORTED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка скасування банківської транзакції")
        return jsonify({"error": "Помилка ABORT"}), 500

    finally:
        cursor.close()
        conn.close()


@app.route("/tx/<tx_id>", methods=["GET"])
def get_transaction(tx_id):
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        cursor.execute(
            "SELECT * FROM bank_transactions WHERE tx_id = %s",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            return jsonify({"error": "Транзакцію не знайдено"}), 404

        return jsonify(row)

    finally:
        cursor.close()
        conn.close()


@app.route("/level1/charge", methods=["POST"])
def level1_charge():
    data = request.get_json(silent=True) or {}
    tx_id = data.get("tx_id")
    user_id = data.get("user_id")
    amount = float(data.get("amount", PRICE))

    if not tx_id or not user_id or amount <= 0:
        return jsonify({"status": "INVALID"}), 400

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        conn.start_transaction()

        cursor.execute(
            "SELECT * FROM bank_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        existing = cursor.fetchone()

        if existing:
            conn.commit()
            if existing["status"] == "L1_CHARGED":
                return jsonify({"status": "CHARGED"})
            return jsonify({"status": existing["status"]}), 409

        cursor.execute(
            """
            UPDATE accounts
            SET balance = balance - %s
            WHERE user_id = %s AND balance >= %s
            """,
            (amount, user_id, amount)
        )

        if cursor.rowcount != 1:
            conn.rollback()
            return jsonify({"status": "REJECTED"}), 402

        cursor.execute(
            """
            INSERT INTO bank_transactions
            (tx_id, user_id, amount, status)
            VALUES (%s, %s, %s, 'L1_CHARGED')
            """,
            (tx_id, user_id, amount)
        )

        conn.commit()
        return jsonify({"status": "CHARGED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка списання коштів Level 1")
        return jsonify({"status": "ERROR"}), 500

    finally:
        cursor.close()
        conn.close()


@app.route("/level1/refund", methods=["POST"])
def level1_refund():
    data = request.get_json(silent=True) or {}
    tx_id = data.get("tx_id")

    if not tx_id:
        return jsonify({"status": "INVALID"}), 400

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        conn.start_transaction()

        cursor.execute(
            "SELECT * FROM bank_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            conn.rollback()
            return jsonify({"status": "NOT_FOUND"}), 404

        if row["status"] == "L1_REFUNDED":
            conn.commit()
            return jsonify({"status": "REFUNDED"})

        if row["status"] != "L1_CHARGED":
            conn.rollback()
            return jsonify({"status": row["status"]}), 409

        cursor.execute(
            """
            UPDATE accounts
            SET balance = balance + %s
            WHERE user_id = %s
            """,
            (row["amount"], row["user_id"])
        )

        cursor.execute(
            """
            UPDATE bank_transactions
            SET status = 'L1_REFUNDED'
            WHERE tx_id = %s
            """,
            (tx_id,)
        )

        conn.commit()
        return jsonify({"status": "REFUNDED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка повернення коштів Level 1")
        return jsonify({"status": "ERROR"}), 500

    finally:
        cursor.close()
        conn.close()


@app.route("/level1/tx/<tx_id>", methods=["GET"])
def get_level1_transaction(tx_id):
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        cursor.execute(
            "SELECT * FROM bank_transactions WHERE tx_id = %s",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            return jsonify({"status": "NOT_FOUND"}), 404

        return jsonify(row)

    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8082, debug=False)

import time

from flask import Flask, request, jsonify
from database import get_connection

app = Flask(__name__)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "працює", "service": "warehouse"})


@app.route("/tx/<tx_id>/prepare", methods=["POST"])
def prepare(tx_id):
    data = request.get_json(silent=True) or {}
    product_id = data.get("product_id", "p1")
    quantity = int(data.get("quantity", 1))

    if quantity <= 0:
        return jsonify({"vote": "NO", "message": "Некоректна кількість"}), 400

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        for attempt in range(5):
            try:
                conn.start_transaction()

                cursor.execute(
                    "SELECT * FROM warehouse_transactions WHERE tx_id = %s FOR UPDATE",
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
                    UPDATE inventory
                    SET quantity = quantity - %s
                    WHERE product_id = %s AND quantity >= %s
                    """,
                    (quantity, product_id, quantity)
                )

                if cursor.rowcount != 1:
                    cursor.execute(
                        """
                        INSERT INTO warehouse_transactions
                        (tx_id, product_id, quantity, status)
                        VALUES (%s, %s, %s, 'REJECTED')
                        """,
                        (tx_id, product_id, quantity)
                    )
                    conn.commit()
                    return jsonify({"vote": "NO", "message": "Недостатньо товару"})

                cursor.execute(
                    """
                    INSERT INTO warehouse_transactions
                    (tx_id, product_id, quantity, status)
                    VALUES (%s, %s, %s, 'PREPARED')
                    """,
                    (tx_id, product_id, quantity)
                )

                conn.commit()
                return jsonify({"vote": "YES", "status": "PREPARED"})

            except Exception as exc:
                conn.rollback()

                error_code = getattr(exc, "errno", None)

                if error_code in (1213, 1205) and attempt < 4:
                    app.logger.warning(
                        "Конфлікт блокування, повторна спроба %s/5",
                        attempt + 2
                    )
                    time.sleep(0.2 * (attempt + 1))
                    continue

                app.logger.exception("Помилка підготовки транзакції складу")
                return jsonify({"vote": "NO", "message": "Помилка складу"}), 500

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
            "SELECT status FROM warehouse_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            conn.rollback()
            return jsonify({"status": "NOT_FOUND"}), 404

        if row[0] == "PREPARED":
            cursor.execute(
                "UPDATE warehouse_transactions SET status = 'COMMITTED' WHERE tx_id = %s",
                (tx_id,)
            )
        elif row[0] != "COMMITTED":
            conn.rollback()
            return jsonify({"status": row[0]}), 409

        conn.commit()
        return jsonify({"status": "COMMITTED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка підтвердження транзакції складу")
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
            "SELECT * FROM warehouse_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            conn.commit()
            return jsonify({"status": "NOT_FOUND"})

        if row["status"] == "PREPARED":
            cursor.execute(
                """
                UPDATE inventory
                SET quantity = quantity + %s
                WHERE product_id = %s
                """,
                (row["quantity"], row["product_id"])
            )
            cursor.execute(
                "UPDATE warehouse_transactions SET status = 'ABORTED' WHERE tx_id = %s",
                (tx_id,)
            )

        conn.commit()
        return jsonify({"status": "ABORTED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка скасування транзакції складу")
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
            "SELECT * FROM warehouse_transactions WHERE tx_id = %s",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            return jsonify({"error": "Транзакцію не знайдено"}), 404

        return jsonify(row)

    finally:
        cursor.close()
        conn.close()


@app.route("/level1/reserve", methods=["POST"])
def level1_reserve():
    data = request.get_json(silent=True) or {}
    tx_id = data.get("tx_id")
    product_id = data.get("product_id", "p1")
    quantity = int(data.get("quantity", 1))

    if not tx_id or quantity <= 0:
        return jsonify({"status": "INVALID"}), 400

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        conn.start_transaction()

        cursor.execute(
            "SELECT * FROM warehouse_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        existing = cursor.fetchone()

        if existing:
            conn.commit()
            if existing["status"] == "L1_RESERVED":
                return jsonify({"status": "RESERVED"})
            return jsonify({"status": existing["status"]}), 409

        cursor.execute(
            """
            UPDATE inventory
            SET quantity = quantity - %s
            WHERE product_id = %s AND quantity >= %s
            """,
            (quantity, product_id, quantity)
        )

        if cursor.rowcount != 1:
            conn.rollback()
            return jsonify({"status": "REJECTED"}), 409

        cursor.execute(
            """
            INSERT INTO warehouse_transactions
            (tx_id, product_id, quantity, status)
            VALUES (%s, %s, %s, 'L1_RESERVED')
            """,
            (tx_id, product_id, quantity)
        )

        conn.commit()
        return jsonify({"status": "RESERVED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка резервування Level 1")
        return jsonify({"status": "ERROR"}), 500

    finally:
        cursor.close()
        conn.close()


@app.route("/level1/release", methods=["POST"])
def level1_release():
    data = request.get_json(silent=True) or {}
    tx_id = data.get("tx_id")

    if not tx_id:
        return jsonify({"status": "INVALID"}), 400

    conn = get_connection()
    cursor = conn.cursor(dictionary=True)

    try:
        conn.start_transaction()

        cursor.execute(
            "SELECT * FROM warehouse_transactions WHERE tx_id = %s FOR UPDATE",
            (tx_id,)
        )
        row = cursor.fetchone()

        if not row:
            conn.rollback()
            return jsonify({"status": "NOT_FOUND"}), 404

        if row["status"] == "L1_RELEASED":
            conn.commit()
            return jsonify({"status": "RELEASED"})

        if row["status"] != "L1_RESERVED":
            conn.rollback()
            return jsonify({"status": row["status"]}), 409

        cursor.execute(
            """
            UPDATE inventory
            SET quantity = quantity + %s
            WHERE product_id = %s
            """,
            (row["quantity"], row["product_id"])
        )

        cursor.execute(
            """
            UPDATE warehouse_transactions
            SET status = 'L1_RELEASED'
            WHERE tx_id = %s
            """,
            (tx_id,)
        )

        conn.commit()
        return jsonify({"status": "RELEASED"})

    except Exception:
        conn.rollback()
        app.logger.exception("Помилка повернення товару Level 1")
        return jsonify({"status": "ERROR"}), 500

    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8081, debug=False)

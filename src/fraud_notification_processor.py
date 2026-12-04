
import os
import psycopg

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "upi_shield")
DB_USER = os.getenv("DB_USER", "airflow")
DB_PASSWORD = os.getenv("DB_PASSWORD")

MAX_RETRIES = 3


def get_connection():
    """Create a new PostgreSQL database connection."""
    return psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


def process_notifications():

    print("\nUPI SHIELD - FRAUD NOTIFICATION PROCESSOR")
    print("-" * 55)

    # Fetch eligible notifications using a short-lived connection.
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT
                    n.notification_id,
                    a.transaction_id,
                    a.customer_id,
                    a.amount,
                    a.reasons
                FROM fraud_notifications n
                JOIN fraud_alerts a
                    ON n.alert_id = a.alert_id
                WHERE n.status IN ('PENDING', 'FAILED')
                  AND n.retry_count < %s
                ORDER BY n.notification_id;
            """, (MAX_RETRIES,))

            notifications = cursor.fetchall()

    print(f"Pending notifications: {len(notifications)}")

    # Display notification previews.
    for notification in notifications:
        notification_id, transaction_id, customer_id, amount, reasons = notification

        print("\nFRAUD ALERT")
        print(f"Notification ID: {notification_id}")
        print(f"Transaction ID: {transaction_id}")
        print(f"Customer ID: {customer_id}")
        print(f"Amount: INR {amount}")
        print(f"Reason: {reasons}")

    print("\nNotification preview completed.")
    print("\nSIMULATING FRAUD NOTIFICATION DELIVERY")
    print("-" * 55)

    successful = 0
    failed = 0

    # Process every notification independently.
    for notification in notifications:

        notification_id = notification[0]

        try:
            # Simulated delivery only — no real email is sent.
            print(f"Simulated delivery for notification {notification_id}")
            
            with get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        UPDATE fraud_notifications
                        SET status = 'SENT',
                            sent_at = NOW(),
                            last_error = NULL
                        WHERE notification_id = %s
                          AND status IN ('PENDING', 'FAILED')
                          AND retry_count < %s;
                    """, (notification_id, MAX_RETRIES))

                    updated = cursor.rowcount

            if updated:
                successful += 1
                print(f"Notification {notification_id} processed successfully.")
            else:
                print(
                    f"Notification {notification_id} was skipped "
                    "(already processed or retry limit reached)."
                )

        except Exception as error:

            failed += 1
            print(f"Notification {notification_id} failed: {error}")

            # Record failure in a separate database transaction.
            try:
                with get_connection() as conn:
                    with conn.cursor() as cursor:
                        cursor.execute("""
                            UPDATE fraud_notifications
                            SET status = 'FAILED',
                                retry_count = retry_count + 1,
                                last_error = %s
                            WHERE notification_id = %s
                              AND status IN ('PENDING', 'FAILED')
                              AND retry_count < %s;
                        """, (str(error), notification_id, MAX_RETRIES))

            except Exception as db_error:
                print(
                    f"Could not record failure for notification "
                    f"{notification_id}: {db_error}"
                )

    print("\nNOTIFICATION PROCESSING SUMMARY")
    print("-" * 55)
    print(f"Successfully processed: {successful}")
    print(f"Failed attempts: {failed}")
    print("\nNotification processing attempt completed.")


if __name__ == "__main__":
    process_notifications()

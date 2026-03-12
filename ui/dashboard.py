import streamlit as st
import psycopg2
import pandas as pd
import time
import plotly.express as px
from datetime import datetime, timedelta

# Page configuration
st.set_page_config(page_title="Payment Simulator Dashboard", layout="wide")

# Connect to PostgreSQL
@st.experimental_singleton
def init_connection():
    try:
        conn = psycopg2.connect(
            host="localhost",
            database="payment_simulator",
            user="user",
            password="password",
            port="5433"
        )
        return conn
    except Exception as e:
        st.error(f"Error connecting to DB: {e}. Is docker-compose running?")
        return None

conn = init_connection()

# Title
st.title("💸 Payment Processing Simulator Dashboard")
st.markdown("Live Feed of Sent & Settled Transactions (Auto-refreshes every 2 seconds)")

if conn:
    # Auto-refresh placeholder
    placeholder = st.empty()

    # Query metrics
    while True:
        try:
            with placeholder.container():
                cursor = conn.cursor()
                
                # Fetch total count and total amount
                cursor.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM settlements")
                total_tx, total_vol = cursor.fetchone()

                # Calculate TPS (Transactions over last 5 seconds)
                five_secs_ago = datetime.now() - timedelta(seconds=5)
                cursor.execute("SELECT COUNT(*) FROM settlements WHERE timestamp > %s", (five_secs_ago,))
                recent_tx = cursor.fetchone()[0]
                tps = max(0, int(recent_tx / 5))

                # Display top row KPI Metrics
                col1, col2, col3 = st.columns(3)
                col1.metric("Total Settled (Count)", f"{total_tx:,}")
                col2.metric("Total Volume ($)", f"${total_vol:,.2f}")
                col3.metric("Live TPS (Last 5s Avg)", f"{tps:,}")

                # Fetch recent transaction history for the table
                st.subheader("Recent Settlements Feed")
                query = "SELECT id, transaction_id, amount, timestamp FROM settlements ORDER BY timestamp DESC LIMIT 20"
                df = pd.read_sql(query, conn)
                
                if not df.empty:
                    df['timestamp'] = pd.to_datetime(df['timestamp'])
                    st.dataframe(
                        df.style.format({"amount": "${:,.2f}"})
                    )
                else:
                    st.info("No settlements found yet. Run the 'make run' command!")
                    
                cursor.close()

        except Exception as e:
            st.error(f"Error reading from database: {e}")
            break

        # Refresh delay
        time.sleep(2)
else:
    st.warning("Please ensure the PostgreSQL database is running via docker-compose (`make docker-up`).")

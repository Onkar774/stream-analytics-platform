import streamlit as st
import pandas as pd
import plotly.express as px
import matplotlib.pyplot as plt

st.set_page_config(page_title="Gold Layer", layout="wide")
st.title("Transaction and User Events Gold Layer")
st.markdown("This page displays the processed events for both transactions and users")

# Load the summary data
@st.cache_data(ttl=60) # Refresh cache every minute
def load_data_transaction():
    return pd.read_parquet("/home/sandh/project-1/data/gold/transaction_events")

@st.cache_data(ttl=60)
def load_data_users():
    return pd.read_parquet("/home/sandh/project-1/data/gold/user_events")

try:

    df_transaction = load_data_transaction()

    user_filter = st.multiselect("Select User ID", options=df_transaction["user_id"].unique())
    type_filter = st.selectbox("Transaction Type", options=["All"] + list(df_transaction["transaction_type"].unique()))

    filtered_df = df_transaction
    if user_filter:
        filtered_df = filtered_df[filtered_df["user_id"].isin(user_filter)]
    if type_filter != "All":
        filtered_df = filtered_df[filtered_df["transaction_type"] == type_filter]

    col1, col2 = st.columns(2)
    col1.metric("Total Transactions", len(filtered_df))
    col2.metric("Total Revenue", f"{filtered_df['purchase_price'].sum():,.2f}")

    currency_totals = df_transaction.groupby("currency")["purchase_price"].sum().sort_values(ascending=False).reset_index()

    fig, ax = plt.subplots(figsize=(8, 5))

    bars = ax.bar(
        currency_totals["currency"], 
        currency_totals["purchase_price"], 
        color='skyblue', 
        edgecolor='#333333', 
        linewidth=1
    )

    ax.bar_label(bars, padding=3, fmt='{:,.2f}')

    ax.set_ylabel("Total Purchase Price", fontsize=10, fontweight='bold')
    ax.set_title("Total Revenue by Currency", fontsize=14, pad=15)

    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)

    st.pyplot(fig)

    df = load_data_users()
    event_counts = df['event_type'].value_counts().sort_values(ascending=False).reset_index()
    event_counts.columns = ['event_type', 'count']

    fig1, ax3 = plt.subplots(figsize=(8, 5))
    bars1 = ax3.bar(
        event_counts["event_type"], 
        event_counts["count"], 
        color='skyblue', 
        edgecolor='#333333', 
        linewidth=1
    )

    ax3.bar_label(bars1, padding=3, fmt='%d')

    ax3.set_ylabel("Total Count", fontsize=10, fontweight='bold')
    ax3.set_title("Total Events by Type", fontsize=14, pad=15)
    ax3.spines['top'].set_visible(False)
    ax3.spines['right'].set_visible(False)

    st.pyplot(fig1)


    device_counts = df['device'].value_counts().sort_values(ascending=False).reset_index()
    device_counts.columns = ['device', 'count']

    fig2, ax2 = plt.subplots(figsize=(8, 5))
    bars2 = ax2.bar(
        device_counts["device"], 
        device_counts["count"], 
        color='skyblue', 
        edgecolor='#333333', 
        linewidth=1
    )


    ax2.bar_label(bars2, padding=3, fmt='%d')


    ax2.set_ylabel("Total Count", fontsize=10, fontweight='bold')
    ax2.set_title("Total Events by Device", fontsize=14, pad=15)
    ax2.spines['top'].set_visible(False)
    ax2.spines['right'].set_visible(False)

    st.pyplot(fig2)
    plt.savefig('device_styled.png')
except Exception as e:
    st.warning("Waiting for Airflow to generate the first summary file...")


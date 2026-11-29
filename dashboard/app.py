from __future__ import annotations

import sys
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.config import PostgresConfig, RedisConfig
from src.db_store import PostgresStore
from src.serving import RedisAnalyticsStore


class CreditRiskDashboard:
    """Streamlit dashboard rendering precomputed CreditFlow analytics from Redis."""

    def __init__(self) -> None:
        self._redis = RedisAnalyticsStore(RedisConfig.from_env())
        self._postgres = PostgresStore(PostgresConfig.from_env())

    def render(self) -> None:
        st.set_page_config(page_title="CreditFlow Risk Analytics", layout="wide")
        st.title("CreditFlow — Real-Time Credit Risk Monitoring")

        auto_refresh = st.sidebar.checkbox("Auto-refresh", value=True)
        refresh_seconds = st.sidebar.slider("Refresh interval (seconds)", 5, 60, 10)
        if st.sidebar.button("Refresh now"):
            st.rerun()

        snapshot = self._fetch_snapshot()
        if snapshot is None:
            st.info(
                "Waiting for the first completed Compute Stream micro-batch in Redis. "
                "Start the pipeline and send events from source/simulator.py."
            )
            self._schedule_refresh(auto_refresh, refresh_seconds)
            return

        self._render_overview(snapshot.get("overview", {}))
        self._render_product_analysis(snapshot.get("product_analysis", {}))
        self._render_customer_segmentation(snapshot.get("customer_segmentation", {}))
        self._render_portfolio_analytics(
            snapshot.get("portfolio_analytics", {}),
            snapshot.get("trends", []),
        )
        self._render_pipeline_status(snapshot.get("pipeline_status", {}), snapshot.get("trends", []))
        self._schedule_refresh(auto_refresh, refresh_seconds)

    def _fetch_snapshot(self) -> dict | None:
        try:
            return self._redis.get_latest_analytics()
        except Exception as exc:
            st.error(f"Unable to connect to Redis serving layer: {exc}")
            return None

    @staticmethod
    def _render_overview(overview: dict) -> None:
        st.header("1. Overview")
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Total Applications", f"{overview.get('total_applications', 0):,}")
        c2.metric("Total Requested Credit", f"${overview.get('total_requested_amount', 0):,.0f}")
        c3.metric("Avg Requested Credit", f"${overview.get('avg_requested_amount', 0):,.0f}")
        c4.metric("Avg Debt-to-Income", f"{overview.get('avg_debt_to_income', 0):.2f}x")
        c5.metric("Latest Batch", str(overview.get("latest_batch_id") or "-"))

    @staticmethod
    def _render_product_analysis(product: dict) -> None:
        st.header("2. Product Analysis")
        col1, col2 = st.columns(2)

        contract_rows = product.get("by_contract_type", [])
        if contract_rows:
            contract_df = pd.DataFrame(contract_rows)
            fig = px.bar(
                contract_df,
                x="contract_type",
                y="total_requested_amount",
                color="contract_type",
                text="applications",
                title="Requested Credit Exposure by Contract Type",
            )
            col1.plotly_chart(fig, use_container_width=True)
            col1.dataframe(contract_df, use_container_width=True)

        region_rows = product.get("by_region_rating", [])
        if region_rows:
            region_df = pd.DataFrame(region_rows)
            fig_region = px.bar(
                region_df,
                x="region_rating",
                y="applications",
                color="avg_requested_amount",
                title="Applications by Region Risk Rating",
            )
            col2.plotly_chart(fig_region, use_container_width=True)
            col2.dataframe(region_df, use_container_width=True)

    @staticmethod
    def _render_customer_segmentation(segmentation: dict) -> None:
        st.header("3. Customer Segmentation")
        col1, col2 = st.columns(2)

        income_rows = segmentation.get("income_bands", [])
        if income_rows:
            income_df = pd.DataFrame(income_rows)
            fig = px.bar(
                income_df,
                x="band",
                y="applications",
                color="avg_requested_amount",
                title="Applications by Income Band",
            )
            col1.plotly_chart(fig, use_container_width=True)

        emp_rows = segmentation.get("employment_types", [])
        if emp_rows:
            emp_df = pd.DataFrame(emp_rows)
            fig_emp = px.bar(
                emp_df,
                x="income_type",
                y="applications",
                color="employment_status",
                title="Income Category & Employment Status",
            )
            col2.plotly_chart(fig_emp, use_container_width=True)

        col3, col4 = st.columns(2)
        enq_rows = segmentation.get("enquiry_distribution", [])
        if enq_rows:
            fig_enq = px.pie(
                pd.DataFrame(enq_rows),
                names="bucket",
                values="applications",
                title="Bureau Enquiries Distribution",
            )
            col3.plotly_chart(fig_enq, use_container_width=True)

        dpd_rows = segmentation.get("dpd_distribution", [])
        if dpd_rows:
            fig_dpd = px.pie(
                pd.DataFrame(dpd_rows),
                names="bucket",
                values="applications",
                title="Social Circle DPD Distribution",
            )
            col4.plotly_chart(fig_dpd, use_container_width=True)

    @staticmethod
    def _render_portfolio_analytics(portfolio: dict, trends: list[dict]) -> None:
        st.header("4. Portfolio Analytics")
        col1, col2 = st.columns(2)

        segments = portfolio.get("segment_summary", [])
        if segments:
            seg_df = pd.DataFrame(segments)
            fig_seg = px.bar(
                seg_df,
                x="segment",
                y="total_exposure",
                color="avg_dti",
                text="share_pct",
                title="Requested Exposure by Rule-Based Descriptive Segment",
            )
            col1.plotly_chart(fig_seg, use_container_width=True)
            col1.dataframe(seg_df, use_container_width=True)

        if trends:
            trend_df = pd.DataFrame(trends)
            fig_trend = px.line(
                trend_df,
                x="timestamp",
                y="total_applications",
                markers=True,
                title="Cumulative Processed Applications Over Batches",
            )
            col2.plotly_chart(fig_trend, use_container_width=True)

        occupations = portfolio.get("top_occupations", [])
        if occupations:
            occ_df = pd.DataFrame(occupations)
            fig_occ = px.bar(
                occ_df,
                x="total_exposure",
                y="occupation",
                orientation="h",
                title="Top 10 Occupations by Requested Credit Exposure",
            )
            col2.plotly_chart(fig_occ, use_container_width=True)

    def _render_pipeline_status(self, status: dict, trends: list[dict]) -> None:
        st.header("5. Pipeline Status")
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Last Batch", str(status.get("batch_id", "-")))
        c2.metric("Batch Processed", f"{status.get('record_count_processed', 0):,}")
        c3.metric("Batch Rejected", f"{status.get('record_count_rejected', 0):,}")
        c4.metric("Duration (ms)", f"{status.get('processing_duration_ms', 0):,.1f}")
        c5.metric("Last Refresh", str(status.get("last_refresh", "-"))[:19])

        try:
            pg_manifest = self._postgres.get_latest_manifest()
            pg_total = self._postgres.get_total_applications()
            if pg_manifest:
                st.caption(
                    f"PostgreSQL Storage: {pg_total:,} total rows | "
                    f"Latest storage batch: {pg_manifest['batch_id']} ({pg_manifest['status']})"
                )
        except Exception:
            pass

        if trends:
            st.subheader("Recent Compute Batches")
            st.dataframe(pd.DataFrame(trends).tail(15), use_container_width=True)

    @staticmethod
    def _schedule_refresh(enabled: bool, interval: int) -> None:
        if enabled:
            time.sleep(interval)
            st.rerun()


if __name__ == "__main__":
    CreditRiskDashboard().render()

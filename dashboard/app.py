"""Dashboard de contrôle aérien (Streamlit), branché sur PostgreSQL/TimescaleDB.

Le temps de référence est la dernière event_time reçue (et non l'horloge murale) :
le tableau de bord reste cohérent pendant un rejeu de données anciennes.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

st.set_page_config(page_title="ATC – télémétrie temps réel", page_icon="✈️", layout="wide")

SEVERITY_COLOR = {"CRITICAL": "#d62728", "HIGH": "#ff7f0e"}
ALERT_LABEL = {
    "SQUAWK_7500": "7500 – intervention illicite",
    "SQUAWK_7600": "7600 – panne radio",
    "SQUAWK_7700": "7700 – urgence générale",
    "ALTITUDE_EXCURSION": "Variation brusque d'altitude",
}


@st.cache_resource
def engine():
    url = URL.create("postgresql+psycopg2", username=os.environ.get("PG_USER", "atc"),
                     password=os.environ.get("PG_PASSWORD"), host=os.environ.get("PG_HOST", "localhost"),
                     port=int(os.environ.get("PG_PORT", "5432")), database=os.environ.get("PG_DB", "atc"))
    return create_engine(url, pool_pre_ping=True, pool_size=3)


def q(sql: str, **params) -> pd.DataFrame:
    with engine().connect() as c:
        return pd.read_sql(text(sql), c, params=params)


def ack(alert_ids: list[str]) -> None:
    with engine().begin() as c:
        c.execute(text("UPDATE alerts SET acknowledged = TRUE, acknowledged_at = now() "
                       "WHERE alert_id = ANY(:ids)"), {"ids": alert_ids})


# ----------------------------------------------------------------------------- barre latérale
st.sidebar.title("✈️ ATC streaming")
refresh_s = st.sidebar.slider("Rafraîchissement (s)", 2, 30, 3)
horizon_min = st.sidebar.slider("Horizon (min d'event time)", 5, 120, 15)
show_acked = st.sidebar.checkbox("Afficher les alertes acquittées", value=False)
st.sidebar.caption("Source : PostgreSQL alimenté par Spark Structured Streaming.")


@st.fragment(run_every=timedelta(seconds=refresh_s))
def live() -> None:
    try:
        ref = q("SELECT max(event_time) AS t FROM aircraft_positions WHERE NOT is_late")["t"].iloc[0]
    except Exception as exc:
        st.error(f"Base inaccessible : {exc}")
        return
    if pd.isna(ref):
        st.info("En attente des premières données (producteur et job Spark démarrés ?)")
        return
    since = ref - pd.Timedelta(minutes=horizon_min)

    alerts = q("""SELECT alert_id, icao24, callsign, alert_type, severity, window_start, window_end, details,
                         first_detected_at, acknowledged
                  FROM alerts WHERE window_end >= :since AND (:acked OR NOT acknowledged)
                  ORDER BY severity = 'CRITICAL' DESC, window_start DESC""", since=since, acked=show_acked)
    open_alerts = alerts[~alerts["acknowledged"]] if not alerts.empty else alerts

    # ---------------------------------------------------------------- bandeau d'alertes
    if not open_alerts.empty:
        latest = open_alerts.sort_values("window_start").groupby(["icao24", "alert_type"]).tail(1)
        for _, a in latest.sort_values(["severity", "window_start"], ascending=[True, False]).iterrows():
            msg = (f"**{ALERT_LABEL.get(a.alert_type, a.alert_type)}** — {a.callsign or '?'} "
                   f"(`{a.icao24}`) — fenêtre {a.window_start:%H:%M}–{a.window_end:%H:%M} UTC")
            (st.error if a.severity == "CRITICAL" else st.warning)(msg, icon="🚨" if a.severity == "CRITICAL" else "⚠️")
    else:
        st.success("Aucune alerte ouverte sur l'horizon affiché.", icon="✅")

    # ---------------------------------------------------------------- indicateurs
    kpi = q("""SELECT
                 (SELECT count(DISTINCT icao24) FROM aircraft_positions
                   WHERE event_time > CAST(:ref AS timestamptz) - interval '2 minutes' AND NOT is_late) AS aircraft,
                 (SELECT count(*) FROM aircraft_positions
                   WHERE event_time > CAST(:ref AS timestamptz) - interval '1 minute') AS msgs_last_min,
                 (SELECT count(*) FROM aircraft_positions WHERE is_late) AS late_total,
                 (SELECT count(*) FROM dlq_messages) AS dlq_total,
                 (SELECT max(watermark) FROM v_current_watermark) AS watermark""", ref=ref).iloc[0]
    c = st.columns(6)
    c[0].metric("Avions actifs (2 min)", int(kpi.aircraft))
    c[1].metric("Messages / min", int(kpi.msgs_last_min))
    c[2].metric("Alertes ouvertes", len(open_alerts),
                delta=f"{(open_alerts['severity'] == 'CRITICAL').sum()} critiques" if len(open_alerts) else None,
                delta_color="inverse")
    c[3].metric("Messages en DLQ", int(kpi.dlq_total))
    c[4].metric("Événements tardifs", int(kpi.late_total))
    c[5].metric("Watermark Spark", "—" if pd.isna(kpi.watermark) else f"{kpi.watermark:%H:%M:%S}",
                help="Les fenêtres se terminant avant le watermark sont définitives.")
    st.caption(f"Dernière event time reçue : {ref:%Y-%m-%d %H:%M:%S} UTC")

    # ---------------------------------------------------------------- carte + liste
    pos = q("""SELECT icao24, callsign, lat, lon, altitude_ft, ground_speed_kt, heading_deg,
                      vertical_rate_fpm, squawk, event_time
               FROM v_latest_positions WHERE event_time > CAST(:ref AS timestamptz) - interval '2 minutes'""", ref=ref)
    alerting = set(open_alerts["icao24"]) if not open_alerts.empty else set()
    pos["statut"] = [("URGENCE" if s in ("7500", "7600", "7700") else "ALERTE" if i in alerting else "NORMAL")
                     for s, i in zip(pos["squawk"], pos["icao24"])]
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Situation aérienne")
        if not pos.empty:
            fig = px.scatter_map(pos, lat="lat", lon="lon", color="statut", hover_name="callsign",
                                 hover_data={"icao24": True, "altitude_ft": True, "ground_speed_kt": True,
                                             "squawk": True, "lat": False, "lon": False},
                                 color_discrete_map={"URGENCE": "#d62728", "ALERTE": "#ff7f0e", "NORMAL": "#1f77b4"},
                                 zoom=6.5, height=480, map_style="carto-positron")
            fig.update_traces(marker={"size": 11})
            fig.update_layout(margin=dict(l=0, r=0, t=0, b=0), legend=dict(orientation="h", y=1.02))
            st.plotly_chart(fig, use_container_width=True, key="map")
    with right:
        st.subheader("Alertes")
        if alerts.empty:
            st.write("—")
        else:
            view = alerts[["severity", "alert_type", "callsign", "icao24", "window_start", "acknowledged"]].copy()
            view["alert_type"] = view["alert_type"].map(lambda t: ALERT_LABEL.get(t, t))
            st.dataframe(view.style.map(lambda s: f"color: white; background-color: {SEVERITY_COLOR.get(s, '')}"
                                        if s in SEVERITY_COLOR else "", subset=["severity"]),
                         hide_index=True, use_container_width=True, height=330)
            to_ack = st.multiselect("Acquitter", options=list(open_alerts["alert_id"]),
                                    format_func=lambda i: "{callsign} · {alert_type} · {window_start:%H:%M}".format(
                                        **open_alerts.set_index("alert_id").loc[i].to_dict()))
            if st.button("Acquitter la sélection", disabled=not to_ack):
                ack(to_ack)
                st.rerun(scope="fragment")

    # ---------------------------------------------------------------- détails
    t1, t2, t3, t4 = st.tabs(["Profil d'altitude", "Fenêtres 1 min", "DLQ", "Pipeline"])
    with t1:
        options = sorted(pos["icao24"]) if not pos.empty else []
        sel = None
        if options:
            default = next((i for i in options if i in alerting), options[0])
            names = dict(zip(pos["icao24"], pos["callsign"]))
            sel = st.selectbox("Avion", options, index=options.index(default),
                               format_func=lambda i: f"{names.get(i) or '?'} ({i})")
        if sel:
            track = q("""SELECT event_time, altitude_ft, vertical_rate_fpm, squawk, is_emergency
                         FROM aircraft_positions WHERE icao24 = :i AND event_time > :since AND NOT is_late
                         ORDER BY event_time""", i=sel, since=since)
            fig = px.line(track, x="event_time", y="altitude_ft", height=300)
            emerg = track[track["is_emergency"]]
            if not emerg.empty:
                fig.add_scatter(x=emerg["event_time"], y=emerg["altitude_ft"], mode="markers",
                                marker=dict(color="#d62728", size=6), name="squawk d'urgence")
            st.plotly_chart(fig, use_container_width=True, key="alt")
    with t2:
        mw = q("""SELECT icao24, callsign, window_start, n_msgs, min_alt_ft, max_alt_ft, alt_delta_ft,
                         max_abs_vrate_fpm, emergency_squawks, is_final
                  FROM v_flight_metrics_status WHERE window_start >= :since
                  ORDER BY window_start DESC, icao24 LIMIT 300""", since=since)
        st.caption("`is_final` : la fenêtre est passée sous le watermark, Spark ne la modifiera plus.")
        st.dataframe(mw, hide_index=True, use_container_width=True)
    with t3:
        reasons = q("SELECT error_reason, count(*) AS n FROM dlq_messages GROUP BY 1 ORDER BY 2 DESC")
        if not reasons.empty:
            st.plotly_chart(px.bar(reasons, x="n", y="error_reason", orientation="h", height=260),
                            use_container_width=True, key="dlq")
        st.dataframe(q("""SELECT detected_at, error_reason, source_partition, source_offset, kafka_key,
                                 left(raw_value, 160) AS raw_value
                          FROM dlq_messages ORDER BY detected_at DESC LIMIT 50"""),
                     hide_index=True, use_container_width=True)
    with t4:
        prog = q("""SELECT recorded_at, query_name, batch_id, num_input_rows, processed_rows_per_sec, trigger_ms,
                           watermark, rows_dropped_by_watermark, state_rows
                    FROM query_progress ORDER BY recorded_at DESC LIMIT 200""")
        if not prog.empty:
            st.plotly_chart(px.line(prog.sort_values("recorded_at"), x="recorded_at", y="num_input_rows",
                                    color="query_name", height=260), use_container_width=True, key="prog")
        st.dataframe(prog.head(30), hide_index=True, use_container_width=True)
        st.dataframe(q("SELECT * FROM batch_audit ORDER BY processed_at DESC LIMIT 30"),
                     hide_index=True, use_container_width=True)


st.title("Contrôle aérien – télémétrie et alertes en temps réel")
live()

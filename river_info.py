"""River Info: searchable reference map and river registry.

The registry is sourced from dashboard_v2.load_coastal_region_specs(). Coordinates
are regional reference points, not verified access points or fishing locations.
"""
import html

import pandas as pd
import pydeck as pdk
import streamlit as st

from dashboard_v2 import load_coastal_region_specs


def _registry_rows():
    rows = []
    for region, rivers in load_coastal_region_specs().items():
        for river in rivers:
            gauges = river.get("Gauges", [])
            rows.append({
                "name": river.get("Name", "Unnamed river"),
                "region": region,
                "lat": float(river["lat"]),
                "lon": float(river["lon"]),
                "target": river.get("T", "Not specified"),
                "low": river.get("Low"),
                "type": river.get("Type", "Not specified"),
                "notes": river.get("N", ""),
                "gauges": gauges,
                "nws_id": river.get("NWS_ID"),
                "noaa_zone": river.get("NOAA_zone"),
                "familiar": bool(river.get("Familiar", False)),
            })
    return rows


def _gauge_text(gauges):
    if not gauges:
        return "No gauge configured"
    labels = []
    for gauge in gauges:
        source = gauge.get("Source", "Unknown")
        site = gauge.get("ID", "Unknown")
        parameter = gauge.get("P")
        proxy = " (proxy)" if gauge.get("Is_Proxy") else ""
        labels.append(f"{source} {site}" + (f" · parameter {parameter}" if parameter else "") + proxy)
    return "; ".join(labels)


def render_river_info():
    st.title("River Info")
    st.caption(
        "Coastal steelhead river reference. Map markers show approximate river-system "
        "reference coordinates, not access points."
    )

    rows = _registry_rows()
    if not rows:
        st.error("The river registry is empty.")
        return

    regions = sorted({r["region"] for r in rows})
    selected_regions = st.multiselect(
        "Regions", regions, default=regions, key="river_info_regions"
    )
    query = st.text_input(
        "Search rivers, regions, gauge IDs, or notes",
        placeholder="e.g. Chetco, Elk River, 14300000",
        key="river_info_search",
    ).strip().casefold()

    visible = []
    for river in rows:
        if river["region"] not in selected_regions:
            continue
        searchable = " ".join([
            river["name"], river["region"], river["target"], river["type"],
            river["notes"], _gauge_text(river["gauges"]),
            river.get("nws_id") or "", river.get("noaa_zone") or "",
        ]).casefold()
        if query and query not in searchable:
            continue
        visible.append(river)

    c1, c2, c3 = st.columns(3)
    c1.metric("Rivers shown", len(visible))
    c2.metric("Regions", len({r["region"] for r in visible}))
    c3.metric("Registry total", len(rows))

    if not visible:
        st.info("No rivers match the selected regions and search.")
        return

    df = pd.DataFrame([
        {"name": r["name"], "region": r["region"], "lat": r["lat"], "lon": r["lon"],
         "target": r["target"], "type": r["type"]}
        for r in visible
    ])
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=df,
        get_position="[lon, lat]",
        get_radius=6500,
        get_fill_color=[24, 115, 160, 210],
        get_line_color=[255, 255, 255, 220],
        line_width_min_pixels=1,
        stroked=True,
        filled=True,
        pickable=True,
        radius_min_pixels=4,
        radius_max_pixels=13,
    )
    view = pdk.ViewState(
        latitude=float(df["lat"].mean()),
        longitude=float(df["lon"].mean()),
        zoom=5.1,
        pitch=0,
    )
    st.pydeck_chart(
        pdk.Deck(
            layers=[layer],
            initial_view_state=view,
            map_style=pdk.map_styles.CARTO_LIGHT,
            tooltip={"html": "<b>{name}</b><br/>{region}<br/>Target: {target}<br/>Type: {type}"},
        ),
        use_container_width=True,
    )

    names = [f'{r["name"]} — {r["region"]}' for r in visible]
    selected_label = st.selectbox("River profile", names, key="river_info_selected")
    selected = visible[names.index(selected_label)]

    st.subheader(selected["name"])
    st.caption(selected["region"])
    m1, m2, m3 = st.columns(3)
    m1.metric("Reference flow / stage", selected["target"])
    m2.metric("River type", selected["type"])
    m3.metric("Low-flow reference", str(selected["low"]) if selected["low"] is not None else "Not specified")

    st.markdown("**Registry notes**")
    st.write(selected["notes"] or "No notes in the current registry.")
    st.markdown("**Monitoring configuration**")
    st.write(_gauge_text(selected["gauges"]))
    if selected["nws_id"]:
        st.write(f"NWPS gauge ID: {selected['nws_id']}")
    if selected["noaa_zone"]:
        st.write(f"NOAA forecast zone: {selected['noaa_zone']}")

    st.markdown("**Reference coordinates**")
    st.code(f'{selected["lat"]:.5f}, {selected["lon"]:.5f}', language=None)
    st.caption(
        "These entries are inherited from the existing coastal dashboard registry. "
        "They are not verified fishing access, public-land boundaries, or wading assessments."
    )

    with st.expander("Show filtered river registry"):
        table = pd.DataFrame([{
            "River": r["name"],
            "Region": r["region"],
            "Target": r["target"],
            "Type": r["type"],
            "Gauge": _gauge_text(r["gauges"]),
            "NWPS": r["nws_id"] or "",
        } for r in visible])
        st.dataframe(table, hide_index=True, use_container_width=True)

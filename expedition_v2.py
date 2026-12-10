import streamlit as st

try:
    from river_info import render_rivers, render_river_map, render_winter_timing
except ImportError:
    def render_rivers():
        st.error("River Info module is unavailable.")
    def render_river_map():
        st.error("River Map module is unavailable.")
    def render_winter_timing():
        st.error("Winter Timing module is unavailable.")

st.set_page_config(layout="wide", page_title="Expedition App V2")

# --- INITIALIZATION ---
# Initialize global session state variables here to prevent AttributeErrors
if 'reset_id' not in st.session_state:
    st.session_state.reset_id = 0

if "page" not in st.session_state:
    st.session_state.page = "home"

# --- IMPORTS ---
# Using try-except blocks to allow safe fallbacks if files are missing during dev
try:
    from dashboard_v2 import render_coastal_dashboard, render_live_gauges
except ImportError as e:
    st.error(f"Error importing dashboard_v2: {e}")
    def render_coastal_dashboard(): st.warning("Dashboard V2 unavailable")
    def render_live_gauges(): st.warning("Live River Gauges unavailable")

try:
    # STRICTLY import from planner_v3 as requested
    from planner_v3 import render_planner, render_weather_dashboard
except ImportError as e:
    st.error(f"Error importing planner_v3: {e}")
    def render_planner(): st.warning("Planner V3 unavailable - check if planner_v3.py exists")
    def render_weather_dashboard(): st.warning("Weather Dashboard unavailable")

# --- HOME SCREEN ---
def render_home():
    st.title("🧭 Expedition App v2.0")
    st.caption("Coastal steelhead planning and field reference")
    st.markdown("---")

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        st.info("🌊 **Coastal Dashboard**\n\nView real-time USGS flows and NOAA forecasts.")
        if st.button("Open Dashboard"):
            st.session_state.page = "dashboard"
            st.rerun()

    with c2:
        st.success("🗺️ **Trip Planner**\n\nPlan expeditions using predictive hydrology and real routing.")
        if st.button("Open Planner"):
            st.session_state.page = "planner"
            st.rerun()

    with c3:
        st.warning("🐟 **River Info**\n\nRiver locations, access, and firsthand notes.")
        if st.button("Open River Info"):
            st.session_state.page = "river_info"
            st.rerun()
        if st.button("Open River Map"):
            st.session_state.page = "river_map"
            st.rerun()

    with c4:
        st.info("📅 **Swinging Info**\n\nDecember–February timing and swinging information.")
        if st.button("Open Swinging Info"):
            st.session_state.page = "winter_timing"
            st.rerun()

    st.markdown("---")
    g1, g2 = st.columns(2)
    with g1:
        st.info("📡 **Live River Gauges**\\n\\nCurrent gauge readings for all configured rivers, grouped by region.")
        if st.button("Open Live River Gauges"):
            st.session_state.page = "gauges"
            st.rerun()
    with g2:
        st.info("🌤️ **Weather Dashboard**\\n\\nThe Trip Planner weather conditions in a standalone view.")
        if st.button("Open Weather Dashboard"):
            st.session_state.page = "weather"
            st.rerun()

def render_page_navigation(current_page):
    pages = [
        ("home", "Home"),
        ("dashboard", "Coastal Dashboard"),
        ("planner", "Trip Planner"),
        ("gauges", "Live River Gauges"),
        ("weather", "Weather Dashboard"),
        ("river_info", "River Info"),
        ("river_map", "River Map"),
        ("winter_timing", "Swinging Info")
    ]
    destinations = [page for page in pages if page[0] != current_page]
    for start in range(0, len(destinations), 4):
        cols = st.columns(4)
        for col, (page_id, label) in zip(cols, destinations[start:start + 4]):
            with col:
                if st.button(label, use_container_width=True, key=f"nav_{current_page}_{page_id}"):
                    st.session_state.page = page_id
                    st.rerun()
    st.divider()

# --- MAIN ROUTING ---
if st.session_state.page == "home":
    render_home()
else:
    render_page_navigation(st.session_state.page)

    if st.session_state.page == "dashboard":
        render_coastal_dashboard()
    elif st.session_state.page == "planner":
        render_planner()
    elif st.session_state.page == "gauges":
        render_live_gauges()
    elif st.session_state.page == "weather":
        render_weather_dashboard()
    elif st.session_state.page == "river_info":
        render_rivers()
    elif st.session_state.page == "river_map":
        render_river_map()
    elif st.session_state.page == "winter_timing":
        render_winter_timing()

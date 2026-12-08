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
    from dashboard_v2 import render_coastal_dashboard
except ImportError as e:
    st.error(f"Error importing dashboard_v2: {e}")
    def render_coastal_dashboard(): st.warning("Dashboard V2 unavailable")

try:
    # STRICTLY import from planner_v3 as requested
    from planner_v3 import render_planner 
except ImportError as e:
    st.error(f"Error importing planner_v3: {e}")
    def render_planner(): st.warning("Planner V3 unavailable - check if planner_v3.py exists")

# --- HOME SCREEN ---
def render_home():
    st.title("🧭 Expedition App v2.0")
    st.caption("Coastal steelhead planning and field reference")
    st.markdown("---")

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        st.info("### 🌊 Coastal Dashboard\\nView real-time USGS flows and NOAA forecasts.")
        if st.button("Open Dashboard"):
            st.session_state.page = "dashboard"
            st.rerun()

    with c2:
        st.success("### 🗺️ Trip Planner\\nPlan expeditions using predictive hydrology & real routing.")
        if st.button("Open Planner"):
            st.session_state.page = "planner"
            st.rerun()

    with c3:
        st.warning("### 🐟 River Info\\nRiver locations, access references, and firsthand notes.")
        if st.button("Open River Info"):
            st.session_state.page = "river_info"
            st.rerun()
        if st.button("Open River Map"):
            st.session_state.page = "river_map"
            st.rerun()

    with c4:
        st.info("### 📅 Winter Timing\\nAudited December–February timing and swinging evidence.")
        if st.button("Open Winter Timing"):
            st.session_state.page = "winter_timing"
            st.rerun()

# --- MAIN ROUTING ---
if st.session_state.page == "home":
    render_home()

elif st.session_state.page == "dashboard":
    if st.button("← Home"):
        st.session_state.page = "home"
        st.rerun()
    render_coastal_dashboard()

elif st.session_state.page == "planner":
    if st.button("← Home"):
        st.session_state.page = "home"
        st.rerun()
    render_planner()

elif st.session_state.page in ("river_info", "river_map", "winter_timing"):
    nav_home, nav_switch, _ = st.columns([1, 1, 5])
    with nav_home:
        if st.button("← Home"):
            st.session_state.page = "home"
            st.rerun()
    with nav_switch:
        if st.session_state.page == "river_info":
            switch_label, switch_page = "River Map", "river_map"
        elif st.session_state.page == "river_map":
            switch_label, switch_page = "River List", "river_info"
        else:
            switch_label, switch_page = "River Info", "river_info"
        if st.button(switch_label):
            st.session_state.page = switch_page
            st.rerun()

    if st.session_state.page == "river_info":
        render_rivers()
    elif st.session_state.page == "river_map":
        render_river_map()
    else:
        render_winter_timing()

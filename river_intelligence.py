import streamlit as st
import streamlit.components.v1 as components
from pathlib import Path

def render_river_intelligence():
    st.title("Winter Steelhead River Intelligence")
    st.caption("Spatial reference map for winter steelhead fly, spey, and switch fishing.")
    st.markdown("Map points include river references, gauges, access locations, hatcheries, and other landmarks. Toggle categories in the layer control. A mapped point is a spatial reference, not a claim that it is a verified or preferred fishing run.")
    map_path = Path(__file__).with_name("rivers_map_enhanced.html")
    if not map_path.exists():
        st.error("River map file is missing: rivers_map_enhanced.html")
        return
    components.html(map_path.read_text(encoding="utf-8"), height=900, scrolling=False)
    st.caption("Leaflet and OpenStreetMap tiles load from public CDNs; internet access is required for map rendering.")

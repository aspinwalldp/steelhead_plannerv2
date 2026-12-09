import streamlit as st
import streamlit.components.v1 as components
from pathlib import Path


def _render_html(filename, height):
    html_path = Path(__file__).with_name(filename)
    if not html_path.is_file():
        st.error(f"River interface file is missing: {filename}")
        return
    components.html(html_path.read_text(encoding="utf-8"), height=height, scrolling=True)


def render_rivers():
    _render_html("river_info.html", 1450)


def render_river_map():
    _render_html("river_map.html", 900)


def render_winter_timing():
    _render_html("winter_timing.html", 2600)

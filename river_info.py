import streamlit as st
import streamlit.components.v1 as components
from pathlib import Path


def render_rivers():
    html_path = Path(__file__).with_name("river_info.html")
    if not html_path.is_file():
        st.error("River Info interface file is missing.")
        return
    components.html(
        html_path.read_text(encoding="utf-8"),
        height=1450,
        scrolling=True,
    )

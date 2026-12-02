"""Streamlit 共用的頁面樣式與區內導覽。"""
from collections import Counter
from pathlib import Path

import streamlit as st


def apply_workspace_style():
    st.html(Path(__file__).with_name('workspace.css'))


def section_nav(label, sections, *, key):
    """一次只執行選取的區段，原生 radio 支援方向鍵與讀屏。"""
    with st.container(key=f'secnav_{key}'):
        return st.radio(label, sections, horizontal=True, key=key, label_visibility='collapsed')


def distinct_labels(labels):
    # Streamlit 以顯示字串對應選項。兩筆外觀相同的交易或報告仍須可單獨選取。
    counts = Counter(labels.values())
    return {key: label if counts[label] == 1 else f'{label} · {key}'
            for key, label in labels.items()}


def retain_fields(fields):
    # Streamlit 會在 widget 離開當頁時清除其值；主動保留尚未送出的輸入。
    for field in fields:
        if field in st.session_state:
            st.session_state[field] = st.session_state[field]


AI_DRAFT_FIELDS = ('ai_report_ticker', 'ai_report_user_focus', 'ai_paste_textarea')
MACRO_DRAFT_FIELDS = ('macro_report_user_focus', 'macro_paste_html')

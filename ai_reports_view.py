"""AI 報告 view (Phase D 從 app.py 抽出)

對應 app_mode == 'ai_reports' 的整段邏輯，包含 2 個 tab:
- 生成報告 (job 放 session_state，背景 thread 跑完寫回結果)
- 報告庫 (列出所有歷史報告 + 預覽)
"""

import logging
import threading
import time

import pandas as pd
import streamlit as st

from workspace_ui import AI_DRAFT_FIELDS, distinct_labels, retain_fields, section_nav
from ui_helpers import _ai_report_job_lock, _ai_report_worker, validate_ticker

logger = logging.getLogger(__name__)


@st.fragment(run_every=2)
def _report_progress(compact=False):
    job = st.session_state.get('ai_report_job')
    if not job or job.get('status') != 'running':
        st.rerun()
    elapsed = int(time.time() - job['start_time'])
    st.info(f"{job['ticker']} 報告正在背景產生，已過 {elapsed // 60} 分 {elapsed % 60} 秒。")
    if compact:
        return
    with _ai_report_job_lock:
        messages = list(job.get('progress', []))
    if messages:
        with st.expander("進度", expanded=True):
            for message in messages:
                st.write(f"• {message}")


def _render_cta_report(report_id):
    import streamlit.components.v1 as components
    from tools.publish_reports import CTA_DIR

    pdf = CTA_DIR / f"{report_id}.pdf"
    try:
        st.download_button("下載原始 PDF", pdf.read_bytes(), file_name=pdf.name,
                           mime="application/pdf", on_click="ignore", icon=":material/download:")
    except OSError as exc:
        logger.warning("讀取 CTA PDF 失敗：%s", exc)
        st.warning("目前無法讀取這份報告的 PDF。")
    try:
        content = (CTA_DIR / f"{report_id}.html").read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        logger.warning("讀取 CTA 網頁版失敗：%s", exc)
        st.warning("目前無法讀取這份報告的網頁版。")
        return
    # srcdoc 預設繼承外層網址，指定基底才能讓目錄連到內嵌報告自己的章節。
    content = content.replace("<head>", '<head><base href="about:srcdoc">', 1)
    content = content.replace("<body>", '<body class="embedded-report">', 1)
    components.html(content, height=720, scrolling=True)


def render_ai_reports():
    """渲染 AI 研究報告庫 mode (2 tabs)。"""
    # ====================================================================
    #  AI 研究報告庫
    # ====================================================================
    from ai_report import (
        generate_report as _gen_report,
        save_report as _save_report,
        load_report_index as _load_index,
        load_report_content as _load_content,
        delete_report as _delete_report,
    )

    st.title("AI 報告")
    section = section_nav("報告工作區", ["報告庫", "建立報告"], key='ai_section')

    if section == "建立報告":
        # ==========================================================
        # [NEW] 背景生成：job 放 session_state，thread 跑完寫回結果
        # 切換 tab / app_mode 都不中斷；每次 rerun 檢查 job 狀態
        # ==========================================================
        _job = st.session_state.get('ai_report_job')

        # --- 處理已完成的 job ---
        if _job and _job.get('status') == 'done':
            _res = _job.get('result') or {}
            st.success(f"✅ **{_job['ticker']}** 報告生成完成！已儲存到報告庫（ID: `{_res.get('rid', 'N/A')}`）")
            st.caption("可在「報告庫」選取並閱讀這份報告。")
            if st.button("清除通知並繼續", key='ai_clear_done'):
                del st.session_state['ai_report_job']
                st.rerun()

        elif _job and _job.get('status') == 'error':
            st.error(f"❌ **{_job['ticker']}** 生成失敗")
            with st.expander("錯誤訊息", expanded=True):
                st.code(_job.get('result') or "(無訊息)", language=None)
            if st.button("清除通知並重試", key='ai_clear_err'):
                del st.session_state['ai_report_job']
                st.rerun()

        # --- 顯示執行中的 banner + 自動刷新 ---
        if _job and _job.get('status') == 'running':
            retain_fields(AI_DRAFT_FIELDS)
            _report_progress()
            return

        # --- 輸入區（執行中時禁用） ---
        st.subheader("建立個股研究報告")
        _is_running = _job is not None and _job.get('status') == 'running'

        _col_t, _ = st.columns([3, 2])
        with _col_t:
            _ai_ticker = st.text_input(
                "股票代號", placeholder="例: 2330, AAPL",
                key='ai_report_ticker',
                disabled=_is_running,
            )
        # 「產出格式」radio 隱藏 (2026-06-04)：一律 HTML（MD 生成/儲存邏輯保留待用，還原 radio 即可切回）
        _ai_format = 'html'

        # 使用者補充關注 / 提問 (2026-06-16)：注入 [USER_FOCUS]，同時作用在全自動 + 產生 Prompt 兩條路
        _ai_user_focus = st.text_area(
            "💭 補充指示 / 想特別問的問題（選填）",
            placeholder="例: 特別注意美國關稅衝擊 / 我覺得這檔要轉機，幫我驗證多空 / 跟聯電比競爭力如何",
            key='ai_report_user_focus',
            disabled=_is_running,
            height=80,
            help="會注入報告 prompt，要求 AI 在敘事中優先回應；不會覆蓋 deterministic 價位或讓 AI 編造數字。",
        )

        # 「🤖 生成研究報告」(本地 CLI 全自動) 按鈕恢復 (2026-06-16)
        # 走 ai_report_pipeline.generate_one_report 全自動 path (同 auto_ai_reports.py)，
        # 背景 thread 跑 + running banner/progress 自動刷新，不卡 UI。
        # 「📋 產生 Prompt 貼 claude.ai」按鈕移到下方「貼回」區塊上方 (備用流程，2026-06-16)。
        _gen_clicked = st.button("🤖 生成研究報告 (全自動)", type="primary",
                                 key='ai_gen_btn', disabled=_is_running,
                                 help="直接用本地 Claude CLI 跑完整報告 (1-3 分鐘)，自動存報告庫")

        if _gen_clicked:
            if not _ai_ticker or not _ai_ticker.strip():
                st.error("請輸入股票代號")
            else:
                _ai_ticker = _ai_ticker.strip().upper()
                is_valid, err_msg = validate_ticker(_ai_ticker)
                if not is_valid:
                    st.error(f"代號格式不正確: {err_msg}")
                else:
                    _focus = (_ai_user_focus or '').strip() or None
                    _new_job = {
                        'ticker': _ai_ticker,
                        'status': 'running',
                        'start_time': time.time(),
                        'progress': [],
                        'result': None,
                        'format': _ai_format,
                        'user_focus': _focus,
                    }
                    st.session_state['ai_report_job'] = _new_job
                    _t = threading.Thread(
                        target=_ai_report_worker,
                        args=(_new_job, _ai_ticker, _ai_format, _focus),
                        daemon=True,
                    )
                    _t.start()
                    st.rerun()

        # === 手動 claude.ai 流程 + 貼回區塊：永遠顯示 ===
        # HTML 模式：從 JSON meta.ticker 自動抓代號（claude.ai 真值優先），form ticker 是 MD fallback
        st.markdown("---")

        # 「📋 產生 Prompt (貼到 claude.ai)」按鈕：移到貼回區塊上方 (備用流程，2026-06-16)
        # 用訂閱 quota 手動跑，不吃 Agent SDK Credit pool。
        _prompt_clicked = st.button("📋 產生 Prompt (貼到 claude.ai)",
                                    key='ai_prompt_btn', disabled=_is_running,
                                    help="組裝 prompt 複製貼到 claude.ai 網頁手動跑（用訂閱 quota，不吃 Agent SDK Credit）")

        if _prompt_clicked:
            if not _ai_ticker or not _ai_ticker.strip():
                st.error("請輸入股票代號")
            else:
                _ai_ticker = _ai_ticker.strip().upper()
                is_valid, err_msg = validate_ticker(_ai_ticker)
                if not is_valid:
                    st.error(f"代號格式不正確: {err_msg}")
                else:
                    from ai_report_pipeline import assemble_prompt_only
                    _focus = (_ai_user_focus or '').strip() or None
                    with st.spinner(f"組裝 {_ai_ticker} prompt 中（10-30 秒，無 LLM call）..."):
                        _r = assemble_prompt_only(_ai_ticker, fmt=_ai_format, user_focus=_focus)
                    if not _r['ok']:
                        st.error(f"組裝失敗: {_r['error']}")
                    else:
                        st.session_state['ai_prompt_result'] = {
                            'ticker': _ai_ticker,
                            'format': _ai_format,
                            'prompt': _r['prompt'],
                            'elapsed_s': _r['elapsed_s'],
                        }

        # --- 顯示組好的 prompt（如果有）---
        _pr = st.session_state.get('ai_prompt_result')
        if _pr:
            _fmt_label = '📊 儀表板 (HTML JSON)' if _pr['format'] == 'html' else '📝 Markdown'
            st.success(
                f"✅ **{_pr['ticker']}** prompt 組裝完成 (`{_fmt_label}`, "
                f"{len(_pr['prompt']):,} chars, {_pr['elapsed_s']:.1f}s)"
            )
            st.caption(
                "💡 點下方「📋 一鍵複製」按鈕複製 prompt → 貼到 claude.ai 對話框"
                "（建議用 Opus 4.7 / Extended Thinking）。Claude 回傳的內容貼到本頁下方"
                "「📥 貼回 claude.ai 輸出」區塊即可存到報告庫。"
            )

            # JS 一鍵複製按鈕 (navigator.clipboard.writeText)
            import streamlit.components.v1 as components
            import html as _htmlmod
            _esc_prompt = _htmlmod.escape(_pr['prompt'])  # 防 </script> 注入
            _btn_html = f"""
            <textarea id="prompt_src_{_pr['ticker']}" style="position:absolute;left:-9999px;">{_esc_prompt}</textarea>
            <button id="copy_btn_{_pr['ticker']}"
                    style="background:#FF4B4B;color:white;border:none;padding:10px 20px;
                           border-radius:8px;font-size:16px;cursor:pointer;font-weight:600;">
              📋 一鍵複製 Prompt 到剪貼簿
            </button>
            <span id="copy_status_{_pr['ticker']}" style="margin-left:12px;color:#0f9d58;font-weight:600;"></span>
            <script>
              document.getElementById("copy_btn_{_pr['ticker']}").addEventListener("click", async () => {{
                const src = document.getElementById("prompt_src_{_pr['ticker']}");
                const status = document.getElementById("copy_status_{_pr['ticker']}");
                try {{
                  if (navigator.clipboard && navigator.clipboard.writeText) {{
                    await navigator.clipboard.writeText(src.value);
                  }} else {{
                    src.style.left = "0"; src.select(); document.execCommand("copy"); src.style.left = "-9999px";
                  }}
                  status.textContent = "✅ 已複製 " + src.value.length.toLocaleString() + " chars";
                  setTimeout(() => {{ status.textContent = ""; }}, 4000);
                }} catch (e) {{
                  status.textContent = "❌ 複製失敗: " + e.message;
                  status.style.color = "#d93025";
                }}
              }});
            </script>
            """
            components.html(_btn_html, height=60)

            # 仍保留 st.code 給「想自己選取或檢視內容」的場景
            with st.expander("📄 顯示 prompt 全文（檢視/手動選取）", expanded=False):
                st.code(_pr['prompt'], language=None)

        st.markdown("#### 📥 貼回 claude.ai 輸出")
        # 「貼回類型」radio 隱藏 (2026-06-04)：一律「整頁 HTML 直存」（JSON 灌模板/MD 路徑邏輯保留待用，還原 radio 即可切回）
        _paste_html_mode = 'fullhtml'
        if _ai_format == 'html' and _paste_html_mode == 'json':
            st.caption(
                "把 claude.ai 的 JSON 回傳貼到下方 → 點「處理並儲存」會自動解析 + 灌模板 + 存到報告庫。"
                "**股票代號直接從 JSON `meta.ticker` 抓**（不靠上方表單）。"
            )
            _paste_placeholder = '{"meta": {"ticker": "CRCL", ...}, ...}'
        elif _ai_format == 'html' and _paste_html_mode == 'fullhtml':
            _paste_ticker_show = _ai_ticker.strip().upper() if _ai_ticker and _ai_ticker.strip() else "(未填)"
            st.caption(
                f"把 claude.ai 直接生好的完整 HTML 頁面貼到下方 → 直接存檔，不再灌本地模板。"
                f"**整頁 HTML 模式必須先在上方輸入股票代號**（=`{_paste_ticker_show}`），用作存檔代號。"
            )
            _paste_placeholder = '<!DOCTYPE html><html>...</html>'
        else:
            _paste_ticker_show = _ai_ticker.strip().upper() if _ai_ticker and _ai_ticker.strip() else "(未填)"
            st.caption(
                f"把 claude.ai 的 markdown 報告貼到下方 → 點「處理並儲存」存到報告庫。"
                f"**Markdown 模式必須先在上方輸入股票代號**（=`{_paste_ticker_show}`），無法從純文字自動抓。"
            )
            _paste_placeholder = 'markdown 報告全文'
        _paste = st.text_area(
            "貼上 claude.ai 輸出",
            value="",
            height=200,
            placeholder=_paste_placeholder,
            key='ai_paste_textarea',
        )
        if st.button("📥 處理並儲存到報告庫", type='primary', key='ai_paste_save_btn',
                     disabled=_is_running):
            if not _paste or not _paste.strip():
                st.error("請先貼上 claude.ai 輸出")
            else:
                try:
                    if _ai_format == 'html' and _paste_html_mode == 'json':
                        from ai_report import render_html_from_claude_output, save_report_html
                        # HTML 路徑：先 ticker fallback 給 render 用做 title 預設，實際存檔用 JSON meta.ticker
                        _fallback_ticker = (_ai_ticker.strip().upper() if _ai_ticker and _ai_ticker.strip() else 'UNKNOWN')
                        with st.spinner("解析 JSON + 灌模板..."):
                            _ok, _html_or_err, _json_data = render_html_from_claude_output(
                                _fallback_ticker, _paste
                            )
                        if not _ok:
                            st.error(f"處理失敗: {_html_or_err}")
                        else:
                            _meta_ticker = str((_json_data.get('meta') or {}).get('ticker', '')).strip().upper()
                            if not _meta_ticker:
                                st.error("JSON `meta.ticker` 為空，請確認 claude.ai 回傳完整")
                            else:
                                # 提示跨代號不一致 (form 填 X 但 claude 回 Y)
                                if _ai_ticker and _ai_ticker.strip() and _ai_ticker.strip().upper() != _meta_ticker:
                                    st.info(
                                        f"ℹ️ 上方表單填的是 `{_ai_ticker.strip().upper()}`，但 JSON `meta.ticker`=`{_meta_ticker}`；"
                                        f"以 JSON 為準存成 **{_meta_ticker}** 報告。"
                                    )
                                _rid = save_report_html(
                                    _meta_ticker, _html_or_err,
                                    json_data=_json_data,
                                )
                                st.success(f"✅ 已存到報告庫 (ID: `{_rid}`)，可到「報告庫」查看")
                                st.session_state.pop('ai_paste_textarea', None)
                    elif _ai_format == 'html' and _paste_html_mode == 'fullhtml':
                        # 整頁 HTML 直存：不解析 JSON、不灌模板、不寫 sidecar；ticker 只能靠上方表單
                        _save_ticker = _ai_ticker.strip().upper() if _ai_ticker else ""
                        if not _save_ticker:
                            st.error("整頁 HTML 模式請在上方「股票代號」欄輸入代號")
                        else:
                            is_valid, err_msg = validate_ticker(_save_ticker)
                            if not is_valid:
                                st.error(f"代號格式不正確: {err_msg}")
                            else:
                                _paste_head = _paste.strip()[:200].lower()
                                if not (_paste_head.startswith('<!doctype') or _paste_head.startswith('<html')):
                                    st.warning("⚠️ 內容不像完整 HTML（沒 `<!DOCTYPE` 或 `<html` 開頭），仍會存檔但可能無法正常顯示。")
                                from ai_report import save_report_html
                                _rid = save_report_html(_save_ticker, _paste, json_data=None)
                                st.success(f"✅ 已存到報告庫 (ID: `{_rid}`)，可到「報告庫」查看")
                                st.session_state.pop('ai_paste_textarea', None)
                    else:
                        # MD 路徑：無法自動抓 ticker，必須靠 form
                        _save_ticker = _ai_ticker.strip().upper() if _ai_ticker else ""
                        if not _save_ticker:
                            st.error("Markdown 模式請在上方「股票代號」欄輸入代號")
                        else:
                            is_valid, err_msg = validate_ticker(_save_ticker)
                            if not is_valid:
                                st.error(f"代號格式不正確: {err_msg}")
                            else:
                                from ai_report import save_report
                                _rid = save_report(_save_ticker, _paste)
                                st.success(f"✅ 已存到報告庫 (ID: `{_rid}`)，可到「報告庫」查看")
                                st.session_state.pop('ai_paste_textarea', None)
                except Exception as _save_err:
                    st.error(f"儲存失敗: {type(_save_err).__name__}: {_save_err}")

    else:
        # 隱藏表單時保留選填問題與還未儲存的報告草稿。
        retain_fields(AI_DRAFT_FIELDS)
        job = st.session_state.get('ai_report_job')
        if job and job.get('status') == 'running':
            _report_progress(compact=True)
        from tools.publish_reports import load_cta_index
        _index = list(_load_index())
        try:
            _index.extend(dict(r, format='cta') for r in load_cta_index())
        except (OSError, ValueError, KeyError) as exc:
            logger.warning("讀取 CTA 目錄失敗：%s", exc)
            st.warning("目前無法讀取 CTA 報告目錄。")

        if not _index:
            with st.container(border=True):
                st.subheader("還沒有研究報告")
                st.write("在「建立報告」輸入股票代號。完成後即可在這裡閱讀或下載。")
        else:
            # Filter
            _all_tickers = sorted(set(r['ticker'] for r in _index))
            _filter_ticker = st.selectbox(
                "篩選股票或市場", ['全部'] + _all_tickers, key='report_filter_ticker')

            _filtered = _index if _filter_ticker == '全部' else [
                r for r in _index if r['ticker'] == _filter_ticker]
            _filtered = sorted(_filtered, key=lambda x: x.get('date', '') + x.get('time', ''), reverse=True)

            st.caption(f"共 {len(_filtered)} 篇報告")

            # 刪除前獨立確認所選的報告 ID。
            @st.dialog("確認刪除報告")
            def _confirm_delete_dialog(report_id, label):
                st.warning(f"確定要刪除 **{label}** 嗎？此操作不可復原。")
                st.caption(f"ID: `{report_id}`")
                _dc1, _dc2 = st.columns(2)
                if _dc1.button("✅ 確認刪除", type='primary', key=f'confirm_del_{report_id}'):
                    _delete_report(report_id)
                    st.rerun()
                if _dc2.button("取消", key=f'cancel_del_{report_id}'):
                    st.rerun()

            # 一份可捲動的索引，避免手機逐列堆疊六個欄位或建立大量刪除按鈕。
            listing = pd.DataFrame([{
                '日期': f"{r.get('date', '')} {r.get('time', '')[:5]}",
                '標的': r['ticker'],
                '報告名稱': r.get('title') or '個股研究報告',
                '格式': {'html': 'HTML', 'cta': '網頁／PDF'}.get(r.get('format'), 'Markdown'),
                '觸發分數': r.get('trigger_score'), '趨勢分數': r.get('trend_score'),
            } for r in _filtered])
            st.dataframe(listing, hide_index=True, width='stretch', height='auto')

            reports = {r['report_id']: r for r in _filtered}
            labels = distinct_labels({
                rid: f"{r.get('date', '')} {r.get('time', '')} · "
                     + (r.get('title') or f"{r['ticker']} · {r.get('format', 'md').upper()}")
                for rid, r in reports.items()
            })
            _report_ids = list(reports)
            _linked_id = st.query_params.get('report')
            _initial_index = _report_ids.index(_linked_id) if _linked_id in reports else None
            _sel_id = st.selectbox("閱讀報告", _report_ids, index=_initial_index,
                                   format_func=labels.__getitem__, key='report_viewer_sel',
                                   placeholder="選擇一份報告")
            if _sel_id is not None:
                _sel_fmt = reports[_sel_id].get('format', 'md')
                if _sel_fmt == 'cta':
                    _render_cta_report(_sel_id)
                    return
                _sel_content = _load_content(_sel_id)

                with st.container(horizontal=True, vertical_alignment="center"):
                    if _sel_content and _sel_fmt == 'html':
                        st.download_button("下載完整 HTML", data=_sel_content,
                                           file_name=f"{_sel_id}.html", mime="text/html",
                                           key="html_download_btn", icon=":material/download:")
                    if st.button("刪除此報告", icon=":material/delete:", key='report_delete_btn'):
                        _confirm_delete_dialog(_sel_id, labels[_sel_id])

                if not _sel_content:
                    st.warning("這筆索引的報告內容無法讀取。")
                elif _sel_fmt == 'html':
                    import streamlit.components.v1 as _components
                    _components.html(_sel_content, height=680, scrolling=True)
                else:
                    st.markdown(_sel_content, unsafe_allow_html=True)
                st.caption("此報告由 AI 根據系統資料生成，供研究參考。")

"""公開主頁提供返回列，報告檔維持原樣，卡片格式符合 CTA 自動同步的核對方式。"""
import json

from tools import publish_reports


def test_home_page_provides_the_way_back_and_leaves_reports_untouched(tmp_path, monkeypatch):
    ai, cta, public = tmp_path / 'ai', tmp_path / 'reports', tmp_path / 'public'
    ai.mkdir()
    cta.mkdir()
    report = ai / '2330_20261217_120000.html'
    report.write_bytes('<html><body>個股原文</body></html>'.encode('utf-8'))
    rid = '2026-12-17_demo_cta'
    record = dict(report_id=rid, ticker='DEMO', title='示範 CTA', date='2026-12-17', time='07:48:00')
    (cta / 'cta_index.json').write_text(json.dumps([record]), encoding='utf-8')
    (cta / f'{rid}.html').write_bytes('<html><body>CTA 原文</body></html>'.encode('utf-8'))
    (cta / f'{rid}.pdf').write_bytes(b'%PDF-1.7')
    monkeypatch.setattr(publish_reports, 'SOURCES', {'ai': ai})
    monkeypatch.setattr(publish_reports, 'CTA_DIR', cta)

    assert publish_reports.sync_files(public) == 3
    home = publish_reports.build_index(public)

    assert home.count('<div id="viewer" hidden>') == 1 and 'href="#home">← 回總覽</a>' in home
    for source, published in ((report, public / 'ai' / report.name),
                              (cta / f'{rid}.html', public / 'cta' / f'{rid}.html'),
                              (cta / f'{rid}.pdf', public / 'cta' / f'{rid}.pdf')):
        assert published.read_bytes() == source.read_bytes()
    # 自動同步在這個位置插入新卡片，並用原始路徑核對。
    assert ('<section class="cta"><h2>CTA 投資報告</h2><div class="grid">'
            f'<a class="card" href="cta/{rid}.html">') in home
    assert f'<a class="card" href="ai/{report.name}">' in home

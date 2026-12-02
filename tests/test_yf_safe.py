"""yf_safe 的回歸測試（2026-11-11）。

釘住的 bug：yfinance 的 `download()` 用模組層級的全域 dict 存結果、由背景 thread 寫入。
兩條 thread 同時呼叫時 A 會拿到 B 的 DataFrame；而且一旦有一次提早返回，殘留的背景 thread
會讓之後**循序**的呼叫也一路拿到前一檔。`load_and_resample` 把欄位上的代號層丟掉後直接存檔
—— 2026-10-30 投資組合頁兩輪執行重疊，9 個美股 price cache 的 10/22～10/28 被寫成別檔的價量
（`GOOG` 存的是 S&P 500、`CRDO` 存的是 `VST`、`TSMX` 存的是 `TSM`）。

全部不連網：`yfinance.Ticker` / `yfinance.download` 都換成替身。
"""
import threading
import time
from pathlib import Path

import pandas as pd
import pytest

import yf_safe

REPO = Path(__file__).resolve().parent.parent
PRICE = {'AAA': 100.0, 'BBB': 200.0}
HISTORY_COLS = ['Open', 'High', 'Low', 'Close', 'Adj Close', 'Volume']   # Ticker.history() 的原始欄序
DOWNLOAD_COLS = sorted(HISTORY_COLS)                                      # yf.download 攤平後的欄序


def _history_frame(ticker, tz='America/New_York', freq='B'):
    """`yf.Ticker(t).history(auto_adjust=False, actions=False)` 的形狀：帶時區索引、單層欄位。"""
    idx = pd.date_range('2026-10-01', periods=12, freq=freq, tz=tz, name='Date')
    price = PRICE.get(ticker, 50.0)
    return pd.DataFrame({c: ([1000.0] if c == 'Volume' else [price]) * len(idx) for c in HISTORY_COLS},
                        index=idx)


def _download_frame(ticker):
    """`yf.download` 單檔回傳的形狀：欄位是 (Price, Ticker) 兩層。"""
    df = _history_frame(ticker, tz=None)
    df.columns = pd.MultiIndex.from_product([df.columns, [ticker]], names=['Price', 'Ticker'])
    return df


class _FakeTicker:
    """`yfinance.Ticker` 替身：各代號回自己的資料，並記下 history() 收到的參數。"""
    calls = []
    result = None        # 設成非 None 時所有代號都回這個（測空結果用）

    def __init__(self, ticker):
        self.ticker = ticker.upper()

    def history(self, **kwargs):
        _FakeTicker.calls.append((self.ticker, kwargs))
        time.sleep(0.05)
        if _FakeTicker.result is not None:
            return _FakeTicker.result
        freq = 'h' if kwargs.get('interval') == '1h' else 'B'
        return _history_frame(self.ticker, freq=freq)


@pytest.fixture
def fake_ticker(monkeypatch):
    _FakeTicker.calls, _FakeTicker.result = [], None
    monkeypatch.setattr('yfinance.Ticker', _FakeTicker)
    return _FakeTicker


class _SharedDictDownload:
    """重現 `yfinance.download` 的毛病：結果放共用 dict，每次呼叫重設它、等到有東西就整包回傳。

    AAA 慢、BBB 快時：AAA 的呼叫還在等，BBB 的結果先進了（已被 BBB 那次呼叫重設過的）dict，
    AAA 的等待條件成立，拿走 BBB 的資料。
    """
    DELAY = {'AAA': 0.15, 'BBB': 0.03}

    def __init__(self):
        self.dfs = {}
        self.calls = 0
        self.active = 0
        self.max_active = 0
        self._count = threading.Lock()

    def download(self, tickers, **_kw):
        ticker = tickers.upper()
        with self._count:
            self.calls += 1
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            self.dfs = {}                                    # = shared._DFS = {}

            def worker():
                time.sleep(self.DELAY[ticker])
                self.dfs[ticker] = _download_frame(ticker)   # 寫進「當下」的 dict

            threading.Thread(target=worker, daemon=True).start()
            while len(self.dfs) < 1:                         # = while len(shared._DFS) < len(tickers)
                time.sleep(0.001)
            return pd.concat(list(self.dfs.values()), axis=1)
        finally:
            with self._count:
                self.active -= 1


@pytest.fixture
def racy_download(monkeypatch):
    fake = _SharedDictDownload()
    monkeypatch.setattr('yfinance.download', fake.download)
    return fake


def _run_together(calls):
    """依序相隔 10ms 起跑 calls = {name: callable}，回 {name: 結果或例外}。"""
    results = {}

    def run(name, fn):
        try:
            results[name] = fn()
        except Exception as e:  # noqa: BLE001 - 測試要檢視例外本身
            results[name] = e

    threads = []
    for name, fn in calls.items():
        t = threading.Thread(target=run, args=(name, fn))
        t.start()
        threads.append(t)
        time.sleep(0.01)
    for t in threads:
        t.join(timeout=10)
    return results


def _tickers(df):
    return set(df.columns.get_level_values('Ticker'))


# ------------------------------------------------- yf_history（單一代號）

def test_history_returns_the_shape_callers_got_from_download(fake_ticker):
    df = yf_safe.yf_history('aaa', period='10y', interval='1d', progress=False,
                            auto_adjust=False, timeout=30)

    assert list(df.columns) == DOWNLOAD_COLS            # 欄序不變，cache CSV 才不會換格式
    assert df.index.tz is None and df.index.name == 'Date'
    assert set(df['Close']) == {PRICE['AAA']}
    ticker, kwargs = fake_ticker.calls[0]
    assert ticker == 'AAA'
    assert kwargs == {'period': '10y', 'start': None, 'end': None, 'interval': '1d',
                      'auto_adjust': False, 'actions': False, 'timeout': 30}


@pytest.mark.parametrize('empty', [pd.DataFrame(), pd.DataFrame(columns=HISTORY_COLS)])
def test_history_failure_is_a_plain_empty_frame(fake_ticker, empty):
    """抓不到（下市 / 限流）時 yfinance 回空表；呼叫端一律用 `.empty` 判斷。"""
    fake_ticker.result = empty
    assert yf_safe.yf_history('AAA', period='5d').empty


def test_history_exception_is_logged_and_becomes_an_empty_frame(monkeypatch, caplog):
    """限流（429）時 yfinance 的 history() 會直接 raise；舊的 yf.download 把它吞成空表，契約要一致。"""
    class _Limited:
        def __init__(self, ticker):
            pass

        def history(self, **kwargs):
            raise RuntimeError('Too Many Requests')

    monkeypatch.setattr('yfinance.Ticker', _Limited)
    with caplog.at_level('WARNING', logger='yf_safe'):
        assert yf_safe.yf_history('AAA', period='5d').empty
    assert 'AAA' in caplog.text and 'Too Many Requests' in caplog.text


def test_history_keeps_timezone_for_intraday_intervals(fake_ticker):
    """比照 download()：只有日線以上才去掉交易所時區。"""
    assert yf_safe.yf_history('AAA', period='5d', interval='1h').index.tz is not None


def test_concurrent_load_and_resample_never_writes_another_tickers_prices(
        fake_ticker, racy_download, monkeypatch):
    """端到端釘住災情：兩條 thread 同時 load_and_resample 不同代號，各自落地的必須是自己的價格。

    舊碼走 `yf.download`（這裡換成會混線的替身）—— AAA 的 cache 會被寫進 BBB 的 200.0。
    """
    import technical_analysis as ta
    saved = {}

    class _CM:
        def load_cache(self, ticker, data_type, force_reload=False):
            return pd.DataFrame(), 'miss', None

        def save_cache(self, ticker, df, data_type):
            saved[ticker] = df.copy()

    monkeypatch.setattr('cache_manager.CacheManager', _CM)

    got = _run_together({t: (lambda t=t: ta.load_and_resample(t)) for t in ('AAA', 'BBB')})

    for ticker in ('AAA', 'BBB'):
        assert not isinstance(got[ticker], Exception), got[ticker]
        closes = set(pd.to_numeric(saved[ticker]['Close']).round(4))
        assert closes == {PRICE[ticker]}, f'{ticker} 的 cache 被寫進別檔的價格：{closes}'
        assert list(saved[ticker].columns) == DOWNLOAD_COLS
    assert racy_download.calls == 0, 'load_and_resample 不可以再經過 yf.download'


# ------------------------------------------------- yf_download（多代號批次）

def test_harness_reproduces_the_mixup_without_the_lock(racy_download):
    """替身自檢：不經 yf_safe 直接並行呼叫，AAA 真的會拿到 BBB 的資料。

    這條若過不了，下面的序列化測試就是在測空氣。
    """
    import yfinance
    got = _run_together({'AAA': lambda: yfinance.download('AAA'),
                         'BBB': lambda: yfinance.download('BBB')})
    assert _tickers(got['AAA']) == {'BBB'}
    assert racy_download.max_active == 2


def test_download_calls_are_serialized_and_get_their_own_data(racy_download):
    got = _run_together({'AAA': lambda: yf_safe.yf_download('AAA'),
                         'BBB': lambda: yf_safe.yf_download('BBB')})
    assert racy_download.max_active == 1, '同一時間只能有一個 yf.download 在跑'
    for ticker in ('AAA', 'BBB'):
        assert _tickers(got[ticker]) == {ticker}


def test_download_rejects_another_tickers_frame(monkeypatch):
    """要 GOOG 卻拿到 ^GSPC 的資料，必須 raise 而不是交出去。"""
    monkeypatch.setattr('yfinance.download', lambda *a, **k: _download_frame('^GSPC'))
    with pytest.raises(yf_safe.YFinanceTickerMismatch) as exc:
        yf_safe.yf_download('GOOG')
    assert 'GOOG' in str(exc.value) and '^GSPC' in str(exc.value)


def test_download_rejects_a_foreign_ticker_mixed_into_the_batch(monkeypatch):
    mixed = pd.concat([_download_frame('AAA'), _download_frame('ZZZ')], axis=1)
    monkeypatch.setattr('yfinance.download', lambda *a, **k: mixed)
    with pytest.raises(yf_safe.YFinanceTickerMismatch):
        yf_safe.yf_download(['AAA', 'BBB'])


@pytest.mark.parametrize('requested', [['AAA', 'BBB'], 'aaa bbb', 'AAA,BBB'])
def test_download_accepts_its_own_batch(monkeypatch, requested):
    both = pd.concat([_download_frame('AAA'), _download_frame('BBB')], axis=1)
    monkeypatch.setattr('yfinance.download', lambda *a, **k: both)
    assert yf_safe.yf_download(requested) is both


@pytest.mark.parametrize('value', [None, pd.DataFrame(), _history_frame('AAA', tz=None)])
def test_download_results_without_a_ticker_level_pass_through(monkeypatch, value):
    """空結果 / 單層欄位（舊版 yfinance）沒有代號可核對，原樣放行。"""
    monkeypatch.setattr('yfinance.download', lambda *a, **k: value)
    assert yf_safe.yf_download(['AAA', 'BBB']) is value


# ------------------------------------------------------------- 防止再犯

def test_app_modules_do_not_call_yf_download_directly():
    """App 行程內的模組（repo 根目錄 *.py）不得直接呼叫 `yf.download`。

    `tools/` 不檢查：那些是各自獨立的單執行緒行程，不會並行呼叫。
    """
    offenders = [p.name for p in sorted(REPO.glob('*.py'))
                 if p.name != 'yf_safe.py' and 'yf.download(' in p.read_text(encoding='utf-8')]
    assert offenders == [], f'直接呼叫 yf.download（不是 thread-safe）：{offenders}'

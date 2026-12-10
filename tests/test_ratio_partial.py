"""Bots ratio_p50 (ratio + cierre parcial) y ratio_be (además SL del resto a la entrada)."""
import pytest

import app as st  # noqa: E402

from test_ratio_zones import _abiertas, _bot, _senal, _solo  # noqa: E402


def _abre(tmp_path, monkeypatch, name, side=st.LONG):
    enviados = []
    bot = _bot(tmp_path, monkeypatch, filtro=False, enviados=enviados)
    _solo(bot, name)
    _senal(bot, side, 1.6)
    (p,) = _abiertas(bot, name)
    enviados.clear()
    return bot, enviados, p


def _tick(bot, px):
    bot._price = lambda sym: px
    bot._check_take_profit("AUSDT")


def test_por_defecto_10_usdt_y_parcial_50_al_3():
    assert st.NOTIONAL_USDT == 10
    for n in st.PARTIAL_ENGINES:
        c = st.load_part_cfg(None, n == st.ENGINE_RATIO_BE)
        assert (c["tp_pct"], c["sl_pct"], c["partial_pct"], c["partial_size"]) == (10, 5, 3, 50)
    assert st.load_part_cfg(None, True)["be_offset"] == 0.2
    assert "be_offset" not in st.load_part_cfg(None, False)
    assert set(st.PARTIAL_ENGINES) <= set(st.RATIO_ENGINES) and set(st.PARTIAL_ENGINES) <= set(st.ZONE_ENGINES)


def test_partial_qty_redondea_hacia_abajo_y_no_parte_lo_imposible():
    assert st.partial_qty(0.1, 50, 0.001) == (0.05, 0.05)
    assert st.partial_qty(7, 50, 1) == (3, 4)
    assert st.partial_qty(1, 50, 1) == (0.0, 1)


def test_ratio_p50_cierra_la_mitad_al_3_y_el_resto_sigue(tmp_path, monkeypatch):
    bot, enviados, p = _abre(tmp_path, monkeypatch, st.ENGINE_RATIO_P50)
    assert p.qty == pytest.approx(0.1) and p.notional == pytest.approx(10.0)
    sl0, tp0 = p.sl_price, p.tp_price
    _tick(bot, 102.9)
    assert not p.parcial_hecho and not enviados
    _tick(bot, 103.0)
    eng = bot.engines[st.ENGINE_RATIO_P50]
    assert eng.positions[p.trade_id] is p and p.parcial_hecho
    assert p.qty == pytest.approx(0.05) and p.notional == pytest.approx(5.0)
    assert (p.sl_price, p.tp_price) == (sl0, tp0)                   # p50 no mueve el SL
    rec = eng.closed_trades[0]
    assert rec["reason"] == st.PARTIAL_REASON and rec["parcial"] and rec["qty"] == pytest.approx(0.05)
    assert rec["trade_id"] == p.trade_id and rec["pnl"] == pytest.approx(0.05 * 3.0)
    (c,) = [e for e in enviados if e["action"] == "close"]
    assert c["quantity"] == pytest.approx(0.05) and c["partial"] is True and c["trade_id"] == p.trade_id
    # Una sola vez por posición; luego cierra el resto por TP.
    _tick(bot, 104.0)
    assert len(eng.closed_trades) == 1
    _tick(bot, 110.5)
    assert not eng.positions and eng.closed_trades[0]["reason"] == "TP"
    resto = eng.closed_trades[0]
    assert resto["qty"] == pytest.approx(0.05) and resto["parcial_hecho"] and resto["qty_inicial"] == pytest.approx(0.1)
    assert eng.total_realized_pnl == pytest.approx(0.05 * 3 + 0.05 * 10)   # el resto cierra en su TP de Binance (110)


def test_ratio_be_mueve_el_sl_del_resto_a_entrada_mas_02(tmp_path, monkeypatch):
    bot, enviados, p = _abre(tmp_path, monkeypatch, st.ENGINE_RATIO_BE, side=st.SHORT)
    _tick(bot, 97.0)                                              # SHORT: +3 % a favor
    assert p.parcial_hecho and p.sl_price == pytest.approx(100 * (1 - 0.002))
    # Un cambio de TP/SL en caliente no le devuelve el SL original al resto.
    bot.set_part_config(st.ENGINE_RATIO_BE, tp_pct=12)
    assert p.sl_price == pytest.approx(99.8) and p.tp_price == pytest.approx(88.0)
    bot.set_part_config(st.ENGINE_RATIO_BE, be_offset=0)
    assert p.sl_price == pytest.approx(100.0)
    bot.set_part_config(st.ENGINE_RATIO_BE, be_offset=0.2)
    _tick(bot, 99.5)
    assert p.trade_id in bot.engines[st.ENGINE_RATIO_BE].positions
    _tick(bot, 99.85)
    eng = bot.engines[st.ENGINE_RATIO_BE]
    assert not eng.positions and eng.closed_trades[0]["reason"] == st.BE_SL_REASON
    assert eng.closed_trades[0]["pnl"] > 0


def test_ratio_p50_no_mueve_el_sl_y_be_cuenta_desde_la_entrada_en_invertidas(tmp_path, monkeypatch):
    bot, _env, p = _abre(tmp_path, monkeypatch, st.ENGINE_RATIO_P50, side=st.SHORT)
    _tick(bot, 97.0)
    assert p.parcial_hecho and p.sl_price == pytest.approx(105.0)


def test_parcial_apagado_con_0(tmp_path, monkeypatch):
    bot, enviados, p = _abre(tmp_path, monkeypatch, st.ENGINE_RATIO_P50)
    bot.set_part_config(st.ENGINE_RATIO_P50, partial_pct=0)
    _tick(bot, 105.0)
    assert not p.parcial_hecho and not enviados


def test_config_valida_y_se_guarda(tmp_path, monkeypatch):
    bot, _env, _p = _abre(tmp_path, monkeypatch, st.ENGINE_RATIO_P50)
    with pytest.raises(ValueError):
        bot.set_part_config(st.ENGINE_RATIO_P50, partial_size=100)
    with pytest.raises(ValueError):
        bot.set_part_config(st.ENGINE_RATIO_P50, be_offset=0.1)      # solo ratio_be
    with pytest.raises(ValueError):
        bot.set_part_config(st.ENGINE_RATIO_BE, sl_pct=100)
    c = bot.set_part_config(st.ENGINE_RATIO_P50, partial_pct=4, partial_size=30)
    assert (c["partial_pct"], c["partial_size"]) == (4, 30)
    assert st.KlineBot._load_settings()["ratio_partial"][st.ENGINE_RATIO_P50]["partial_size"] == 30


def test_api_ratio_configura_los_bots_con_parcial(tmp_path, monkeypatch):
    bot, _env, _p = _abre(tmp_path, monkeypatch, st.ENGINE_RATIO_BE)
    monkeypatch.setattr(st, "bot", bot)
    c = st.app.test_client()
    r = c.post("/api/ratio", json={"engine": "ratio_be", "partial_pct": 2.5, "be_offset": 0.3, "ratio_exit": False}).get_json()
    assert r["ok"] and r["partial_pct"] == 2.5 and r["be_offset"] == 0.3 and r["ratio_exit"] is False
    assert c.post("/api/ratio", json={"engine": "ratio_p50", "partial_size": 0}).status_code == 400
    assert c.post("/api/ratio", json={"engine": "ratio_p50", "partial_pct": "x"}).status_code == 400
    snap = c.get("/api/ratio").get_json()
    assert snap["part"]["ratio_be"]["be_offset"] == 0.3


def test_csv_lleva_las_columnas_del_parcial():
    for col in ("parcial", "parcial_hecho", "parcial_qty", "parcial_precio", "qty_inicial", "senal_ratio"):
        assert col in st.TRADE_CSV_COLS

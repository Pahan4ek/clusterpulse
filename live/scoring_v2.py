"""scoring_v2.py — двухосевой скоринг ClusterPulse v2 (Trap Risk x Organicity) + TreeSHAP.

Объединяет:
  1. Базовую GBDT-вероятность P_v1(trap) из обученной модели model/live_model.json (не ломая v1!);
  2. Точный TreeSHAP-разбор базовой модели (чистый Python);
  3. Бесплатные 0-RPC сигналы Mirage (All-In бёрнеры, Jito tx_index, Fee Payer, ComputeBudget, ALT)
     и 7-дневный Cabal Co-Trading Graph в виде прозрачных аддитивных лог-оддс поправок;
  4. Вторую ось — Organicity Score (0..100): энтропия роутеров, доля живых не-all-in кошельков,
     отсутствие кабал-связей, кэш профитных трейдеров, cashback.

4 квадранта вердикта:
  - ORGANIC     (низкий Trap Risk, высокая Organicity)  -> чистый органический запуск
  - HOT_RISK    (высокий Trap Risk, высокая Organicity) -> опасный, но живой спрос (где 70% «ложных» red!)
  - BOT_CHURN   (низкий Trap Risk, низкая Organicity)   -> боты крутят объём без розницы
  - LETHAL_TRAP (высокий Trap Risk, низкая Organicity)  -> чистая бойня для розницы!
"""
import math

from live.model import _sigmoid

SHAP_LABELS_EN = {
    "dev_supply": "dev slot-0 supply",
    "nondev_s0": "non-dev slot-0 bundle",
    "s2_supply": "slots 0-2 supply",
    "s0_buyers": "slot-0 buyers",
    "multi_tx": "multi-wallet launch txs",
    "max_wal_per_tx": "wallets per tx",
    "dev_prev_30d": "dev launches (30d)",
    "dev_prev_grad": "dev graduations (30d)",
    "dev_grad_rate": "dev graduation rate",
    "comp_before": "same-ticker launches (30m)",
    "n_wal_10s": "active wallets (10s)",
    "net_supply_10s": "net supply bought (10s)",
}

SHAP_LABELS_RU = {
    "dev_supply": "выкуп дева в слоте 0",
    "nondev_s0": "выкуп чужих в слоте 0",
    "s2_supply": "выкуп за слоты 0-2",
    "s0_buyers": "покупателей в слоте 0",
    "multi_tx": "мульти-кошельковые tx",
    "max_wal_per_tx": "кошельков в 1 tx",
    "dev_prev_30d": "запусков дева (30д)",
    "dev_prev_grad": "выходов дева на AMM",
    "dev_grad_rate": "доля выходов дева",
    "comp_before": "дублей тикера (30м)",
    "n_wal_10s": "кошельков за 10 с",
    "net_supply_10s": "чистый выкуп за 10 с",
}


def compute_organicity(f10, v2):
    """Ось 2: Organicity Score (0..100). Чем выше — тем больше признаков живого человеческого спроса."""
    n_nb = v2.get("n_nondev_buyers_10s", 0)
    if n_nb == 0:
        return 15.0

    # 1. Разнообразие терминалов/роутеров (0..35 баллов): 1 скрипт = 0, 4+ терминала = 35
    ent = v2.get("router_entropy_10s", 0.0)
    direct = v2.get("direct_share_10s")
    router_pts = 35.0 * ent
    if direct is not None and direct > 0.85 and n_nb >= 3:
        router_pts *= 0.35

    # 2. Не-бёрнеры (0..25 баллов): живые кошельки не заходят all-in на 90% баланса
    all_in_gt85 = v2.get("all_in_gt85_share")
    if all_in_gt85 is not None:
        burner_pts = 25.0 * (1.0 - all_in_gt85)
    else:
        # фоллбэк без Mirage pre_balances: смотрим на однородность сумм покупок
        burner_pts = 18.0 * (1.0 - min(1.0, v2.get("dup_sol_share_10s", 0.0)))

    # 3. Независимость входов (0..20 баллов): нет copaid, нет кабал-повторов, нет Jito-связки
    indep = 20.0
    copaid = v2.get("copaid_ratio")
    if copaid is not None:
        indep -= 12.0 * copaid
    if v2.get("is_repeat_cabal"):
        indep -= 14.0
    elif v2.get("cabal_share", 0.0) > 0:
        indep -= 8.0 * v2["cabal_share"]
    if v2.get("contiguous_s0_run", 0) >= 3:
        indep -= 8.0
    indep = max(0.0, indep)

    # 4. Рыночное здоровье и репутация кошельков (0..20 баллов)
    health = 10.0
    # уникальные живые покупатели
    health += min(6.0, max(0.0, (n_nb - 2) * 0.8))
    # бонус за известных органических трейдеров, штраф за известных кабал-снайперов
    health += 8.0 * v2.get("organic_trader_share", 0.0)
    health -= 12.0 * v2.get("known_sniper_share", 0.0)
    # ранний флип в первые 10 с снижает органичность
    health -= 10.0 * v2.get("early_flip_share_10s", 0.0)
    if v2.get("is_cashback_enabled"):
        health += 4.0
    if v2.get("uri_reused", 0) >= 2:
        health -= 6.0
    health = max(0.0, min(20.0, health))

    score = max(0.0, min(100.0, router_pts + burner_pts + indep + health))
    # Anti-spoofing guard: extreme early supply capture cannot masquerade as high organicity via router-splitting.
    s0_tot = (f10.get("dev_supply") or 0.0) + (f10.get("nondev_s0") or 0.0)
    s2_tot = f10.get("s2_supply") or 0.0
    if s2_tot >= 0.45 or s0_tot >= 0.40:
        score = min(score, 48.0)
    return round(score, 1)


def evaluate(model, f10, v2, lang="en", compute_shap="auto"):
    """Полный 2D-скоринг запуска: Trap Risk + Organicity + TreeSHAP waterfall + 0-RPC флаги.
    compute_shap='auto': полный 250-деревьев TreeSHAP считается для yellow/red и запусков с v2-флагами
    (экономит CPU на ~90% спокойных зелёных запусков — <0.3 мс на запуск!).
    """
    raw_logit = model.raw_predict(f10)
    pred_v1 = _sigmoid(raw_logit)
    model._ensure_shap_meta()
    exp_logit = model._expected_logit
    base_prob = _sigmoid(exp_logit)

    # --- 0-RPC и Cabal лог-оддс поправки поверх базовой модели ---
    # Ограничены сверху, чтобы не перекашивать калибровку; каждая явно попадает в waterfall!
    boosts = []  # (key, label_en, label_ru, val_str, delta_logit)
    all_in_gt85 = v2.get("all_in_gt85_share")
    if all_in_gt85 is not None and all_in_gt85 >= 0.50 and v2.get("n_nondev_buyers_10s", 0) >= 3:
        dl = 0.85 * min(1.0, (all_in_gt85 - 0.30) / 0.70)
        boosts.append(("all_in_burners", f"all-in burners ({all_in_gt85:.0%})",
                       f"all-in бёрнеры ({all_in_gt85:.0%})", f"{all_in_gt85:.0%}", dl))

    pre_cv = v2.get("pre_balance_cv")
    if pre_cv is not None and pre_cv <= 0.12:
        boosts.append(("uniform_pre_bal", f"identical pre-balances (CV={pre_cv:.2f})",
                       f"одинаковые балансы (CV={pre_cv:.2f})", f"{pre_cv:.2f}", 0.55))

    contig = v2.get("contiguous_s0_run", 0)
    jito_b = v2.get("jito_bundled_s0_buyers", 0)
    if contig >= 3 or jito_b >= 2:
        dl = 0.75 if (contig >= 3 and jito_b >= 2) else 0.50
        boosts.append(("jito_bundle", f"Jito slot-0 bundle ({max(contig, jito_b)} tx in a row)",
                       f"Jito-бандл в слоте 0 ({max(contig, jito_b)} подряд)", f"{max(contig, jito_b)}", dl))

    copaid = v2.get("copaid_ratio")
    if (copaid is not None and copaid >= 0.30) or v2.get("dev_paid_for_others", 0) >= 1:
        dl = 0.80 if v2.get("dev_paid_for_others", 0) >= 1 else 0.55 * copaid
        boosts.append(("copaid_feepayer", f"shared Fee Payer ({(copaid or 0):.0%})",
                       f"общий Fee Payer ({(copaid or 0):.0%})", f"{(copaid or 0):.0%}", dl))

    if v2.get("shared_alt_buyers", 0) >= 3:
        n_alt = v2["shared_alt_buyers"]
        boosts.append(("shared_alt", f"shared custom ALT ({n_alt} buyers)",
                       f"общая таблица ALT ({n_alt} ботов)", str(n_alt), 0.45))

    if v2.get("is_repeat_cabal"):
        co = v2.get("cabal_max_co", 3)
        nw = len(v2.get("cabal_wallets", ()))
        boosts.append(("repeat_cabal", f"repeat cabal ({nw} wallets, {co}x launches)",
                       f"кабал-повтор ({nw} кош., x{co} запусков)", f"x{co}", 0.95))

    if v2.get("uri_reused", 0) >= 2:
        u = v2["uri_reused"]
        boosts.append(("uri_reused", f"reused metadata URI ({u}x in 24h)",
                       f"повтор IPFS URI ({u}x за 24ч)", f"{u}x", 0.35))

    # Позитивные контр-сигналы (снижают риск ложных срабатываний на живых запусках, но демпфируются при экстремальном захвате supply!)
    s0_tot = (f10.get("dev_supply") or 0.0) + (f10.get("nondev_s0") or 0.0)
    s2_tot = f10.get("s2_supply") or 0.0
    spoof_damp = 0.25 if (s2_tot >= 0.45 or s0_tot >= 0.40) else 1.0
    if v2.get("n_progs_10s", 0) >= 4 and v2.get("router_entropy_10s", 0.0) >= 0.75:
        np = v2["n_progs_10s"]
        boosts.append(("router_diversity", f"{np} distinct terminals/routers",
                       f"{np} разных терминалов", str(np), -0.40 * spoof_damp))

    if v2.get("is_cashback_enabled"):
        boosts.append(("cashback_coin", "cashback enabled (fees -> traders)",
                       "кэшбэк-монета (комиссии трейдерам)", "on", -0.25 * spoof_damp))

    total_boost_logit = max(-0.8, min(2.2, sum(b[4] for b in boosts)))
    v2_logit = raw_logit + total_boost_logit
    pred_v2 = _sigmoid(v2_logit)

    need_shap = (compute_shap == "always") or (
        compute_shap == "auto" and (pred_v1 >= model.yellow or pred_v2 >= model.yellow or any(b[4] > 0 for b in boosts))
    )
    if need_shap:
        top_shap, _ = model.shap_reasons(f10, top=5, min_abs_prob=0.002)
    else:
        top_shap = []

    # Единый аддитивный waterfall в процентах вероятности:
    # base_prob + sum(all delta_prob) == pred_v2!
    d_total = v2_logit - exp_logit
    scale = ((pred_v2 - base_prob) / d_total) if abs(d_total) > 1e-12 else (pred_v2 * (1.0 - pred_v2))

    lbl_map = SHAP_LABELS_RU if lang == "ru" else SHAP_LABELS_EN
    waterfall = []
    for f, v, _, dl in top_shap:
        dp = dl * scale
        if abs(dp) >= 0.004:
            waterfall.append({
                "key": f,
                "label": lbl_map.get(f, f),
                "value": v,
                "delta_pct": round(dp * 100.0, 1),
                "source": "gbdt_shap",
            })
    for key, l_en, l_ru, v_str, dl in boosts:
        dp = dl * scale
        if abs(dp) >= 0.004:
            waterfall.append({
                "key": key,
                "label": l_ru if lang == "ru" else l_en,
                "value": v_str,
                "delta_pct": round(dp * 100.0, 1),
                "source": "v2_forensics",
            })
    waterfall.sort(key=lambda x: -abs(x["delta_pct"]))
    waterfall = waterfall[:6]

    organicity = compute_organicity(f10, v2)
    trap_pct = round(pred_v2 * 100.0, 1)

    # 4 квадранта
    high_risk = pred_v2 >= model.red
    mid_risk = pred_v2 >= model.yellow
    high_org = organicity >= 55.0

    if high_risk and not high_org:
        quadrant = "LETHAL_TRAP"
        level_v2 = "red"
    elif high_risk and high_org:
        quadrant = "HOT_RISK"
        level_v2 = "red" if pred_v2 >= min(0.65, model.red * 1.8) else "yellow"
    elif (not mid_risk) and high_org:
        quadrant = "ORGANIC"
        level_v2 = "green"
    elif (not mid_risk) and (not high_org):
        quadrant = "BOT_CHURN"
        level_v2 = "green"
    else:
        quadrant = "HOT_RISK" if high_org else "LETHAL_TRAP"
        level_v2 = "yellow"

    flags = [b[0] for b in boosts if b[4] > 0]
    return {
        "base_prob": round(base_prob, 5),
        "pred_v1": round(pred_v1, 5),
        "pred_v2": round(pred_v2, 5),
        "trap_risk_pct": trap_pct,
        "organicity": organicity,
        "quadrant": quadrant,
        "level_v1": model.level(pred_v1),
        "level_v2": level_v2,
        "flags": flags,
        "waterfall": waterfall,
    }

"""model.py — инференс модели из model/live_model.json без sklearn + чистый Python TreeSHAP.

Формат узла:
  7 полей (v1): [feature_idx, threshold, missing_go_to_left, left, right, is_leaf, value]
  8 полей (v2): [..., count]  — число обучающих примеров в узле для точного весового TreeSHAP.

TreeSHAP (Lundberg et al.) работает для обоих форматов (при отсутствии count используется
структурный вес поддерева), гарантирует локальную точность:
  expected_logit + sum(shap_logits) == raw_logit (погрешность < 1e-9)
и раскладывает итоговую вероятность P(trap) на аддитивные вклады в процентах.
"""
import json
import math
from pathlib import Path


def _sigmoid(x):
    if x >= 0:
        z = math.exp(-x)
        return 1.0 / (1.0 + z)
    z = math.exp(x)
    return z / (1.0 + z)


def _node_covers(nodes):
    """Веса узлов поддерева: count (если есть 8-е поле), иначе число листьев поддерева."""
    n = len(nodes)
    cov = [0.0] * n
    has_count = n > 0 and len(nodes[0]) >= 8
    if has_count:
        for i, nd in enumerate(nodes):
            cov[i] = max(float(nd[7]), 1.0)
        return cov
    # снизу вверх: лист = 1, внутренний узел = left + right
    def calc(i):
        nd = nodes[i]
        if nd[5]:
            cov[i] = 1.0
        else:
            cov[i] = calc(nd[3]) + calc(nd[4])
        return cov[i]
    if n:
        calc(0)
    return cov


def _tree_expected(nodes, cov, i=0):
    nd = nodes[i]
    if nd[5]:
        return nd[6]
    l, r = nd[3], nd[4]
    w = cov[l] + cov[r]
    return (cov[l] * _tree_expected(nodes, cov, l) + cov[r] * _tree_expected(nodes, cov, r)) / w


def _extend(m, pz, po, pi):
    """EXTEND из TreeSHAP (Lundberg et al., Algorithm 2)."""
    L = len(m)
    out = [list(e) for e in m]
    out.append([pi, pz, po, 1.0 if L == 0 else 0.0])
    for i in range(L - 1, -1, -1):
        out[i + 1][3] += po * out[i][3] * (i + 1) / (L + 1)
        out[i][3] = pz * out[i][3] * (L - i) / (L + 1)
    return out


def _unwind(m, idx):
    """UNWIND: обращает шаг EXTEND для элемента idx."""
    L = len(m) - 1
    n = m[L][3]
    pz, po = m[idx][1], m[idx][2]
    out = [list(m[j]) for j in range(L)]
    for j in range(L - 1, -1, -1):
        if po != 0.0:
            t = out[j][3]
            out[j][3] = n * (L + 1) / ((j + 1) * po)
            n = t - out[j][3] * pz * (L - j) / (L + 1)
        else:
            out[j][3] = (out[j][3] * (L + 1)) / (pz * (L - j))
    for j in range(idx, L):
        out[j][0] = m[j + 1][0]
        out[j][1] = m[j + 1][1]
        out[j][2] = m[j + 1][2]
    return out


def _unwound_sum(m, idx):
    """Сумма весов пути после удаления элемента idx."""
    L = len(m) - 1
    n = m[L][3]
    pz, po = m[idx][1], m[idx][2]
    total = 0.0
    if po != 0.0:
        for j in range(L - 1, -1, -1):
            tmp = n / ((j + 1) * po)
            total += tmp * (L + 1)
            n = m[j][3] - tmp * pz * (L - j)
    else:
        for j in range(L - 1, -1, -1):
            total += (m[j][3] * (L + 1)) / (pz * (L - j))
    return total


class Model:
    def __init__(self, path):
        obj = json.loads(Path(path).read_text(encoding="utf-8"))
        self.features = obj["features"]
        self.baseline = obj["baseline"]
        self.trees = obj["trees"]
        self.meta = {k: v for k, v in obj.items() if k not in ("trees",)}
        self.red = obj["thresholds"]["p98"]
        self.yellow = obj["thresholds"]["p90"]
        self._covers = None
        self._expected_logit = None

    def _ensure_shap_meta(self):
        if self._covers is None:
            self._covers = [_node_covers(t) for t in self.trees]
            self._expected_logit = self.baseline + sum(
                _tree_expected(t, c) for t, c in zip(self.trees, self._covers)
            )

    def _tree(self, nodes, x):
        i = 0
        while True:
            nd = nodes[i]
            f, thr, miss_left, left, right, leaf, val = nd[0], nd[1], nd[2], nd[3], nd[4], nd[5], nd[6]
            if leaf:
                return val
            v = x[f]
            if v is None or (isinstance(v, float) and math.isnan(v)):
                i = left if miss_left else right
            else:
                i = left if v <= thr else right

    def _vec(self, feats: dict):
        x = [feats.get(f) for f in self.features]
        return [None if v is None else float(v) for v in x]

    def raw_predict(self, feats: dict) -> float:
        x = self._vec(feats)
        return self.baseline + sum(self._tree(t, x) for t in self.trees)

    def predict(self, feats: dict) -> float:
        return _sigmoid(self.raw_predict(feats))

    def level(self, p: float) -> str:
        return "red" if p >= self.red else "yellow" if p >= self.yellow else "green"

    def shap_values(self, feats: dict):
        """Точный TreeSHAP на чистом Python (0 внешних библиотек).

        Возвращает dict:
          expected_logit, raw_logit, base_prob, pred_prob,
          logit_shap: {feature: delta_logit},
          prob_shap:  {feature: delta_prob}  (sum(prob_shap) + base_prob == pred_prob)
        """
        self._ensure_shap_meta()
        x = self._vec(feats)
        phi = [0.0] * len(self.features)
        isnan = math.isnan

        for nodes, cov in zip(self.trees, self._covers):
            # быстрая рекурсия с кортежами (без лишнего копирования подсписков)
            def recurse(j, md, mz, mo, mw, pz, po, pi):
                L = len(md)
                nd_d = md + (pi,)
                nd_z = mz + (pz,)
                nd_o = mo + (po,)
                nw = list(mw) + [1.0 if L == 0 else 0.0]
                inv = 1.0 / (L + 1)
                for i in range(L - 1, -1, -1):
                    wi = nw[i]
                    nw[i + 1] += po * wi * (i + 1) * inv
                    nw[i] = pz * wi * (L - i) * inv
                nd = nodes[j]
                if nd[5]:  # leaf
                    vj = nd[6]
                    L1 = L  # len(nd_d) - 1
                    for idx in range(1, L1 + 1):
                        n = nw[L1]
                        z_i, o_i = nd_z[idx], nd_o[idx]
                        total = 0.0
                        if o_i != 0.0:
                            for k in range(L1 - 1, -1, -1):
                                tmp = n / ((k + 1) * o_i)
                                total += tmp * (L1 + 1)
                                n = nw[k] - tmp * z_i * (L1 - k)
                        else:
                            for k in range(L1 - 1, -1, -1):
                                total += (nw[k] * (L1 + 1)) / (z_i * (L1 - k))
                        phi[nd_d[idx]] += total * (o_i - z_i) * vj
                    return
                f, thr, miss_left, left, right = nd[0], nd[1], nd[2], nd[3], nd[4]
                v = x[f]
                go_left = bool(miss_left) if (v is None or isnan(v)) else (v <= thr)
                hot, cold = (left, right) if go_left else (right, left)
                iz = io = 1.0
                # разматываем, если фича f уже была на пути
                if f in nd_d[1:]:
                    idx = nd_d.index(f, 1)
                    iz, io = nd_z[idx], nd_o[idx]
                    L1 = L
                    n = nw[L1]
                    uw = nw[:L1]
                    for k in range(L1 - 1, -1, -1):
                        if io != 0.0:
                            t = uw[k]
                            uw[k] = n * (L1 + 1) / ((k + 1) * io)
                            n = t - uw[k] * iz * (L1 - k) / (L1 + 1)
                        else:
                            uw[k] = (uw[k] * (L1 + 1)) / (iz * (L1 - k))
                    nd_d = nd_d[:idx] + nd_d[idx + 1:]
                    nd_z = nd_z[:idx] + nd_z[idx + 1:]
                    nd_o = nd_o[:idx] + nd_o[idx + 1:]
                    nw_t = tuple(uw)
                else:
                    nw_t = tuple(nw)
                rj = cov[left] + cov[right]
                recurse(hot, nd_d, nd_z, nd_o, nw_t, iz * (cov[hot] / rj), io, f)
                recurse(cold, nd_d, nd_z, nd_o, nw_t, iz * (cov[cold] / rj), 0.0, f)

            recurse(0, (), (), (), (), 1.0, 1.0, -1)

        raw = self.baseline + sum(self._tree(t, x) for t in self.trees)
        exp_logit = self._expected_logit
        p_base = _sigmoid(exp_logit)
        p_pred = _sigmoid(raw)
        d_logit = raw - exp_logit
        scale = ((p_pred - p_base) / d_logit) if abs(d_logit) > 1e-12 else (p_pred * (1.0 - p_pred))

        logit_map = {f: phi[i] for i, f in enumerate(self.features)}
        prob_map = {f: phi[i] * scale for i, f in enumerate(self.features)}
        return {
            "expected_logit": exp_logit,
            "raw_logit": raw,
            "base_prob": p_base,
            "pred_prob": p_pred,
            "logit_shap": logit_map,
            "prob_shap": prob_map,
        }

    def shap_reasons(self, feats: dict, top=4, min_abs_prob=0.005):
        """Топ факторов TreeSHAP: [(feature, value, delta_prob, delta_logit), ...]."""
        sh = self.shap_values(feats)
        items = []
        for f, dp in sh["prob_shap"].items():
            if abs(dp) >= min_abs_prob:
                items.append((abs(dp), f, feats.get(f), dp, sh["logit_shap"][f]))
        items.sort(key=lambda t: -t[0])
        return [(f, v, dp, dl) for _, f, v, dp, dl in items[:top]], sh

    def reasons(self, feats: dict, top=3, min_lift=2.0, min_n=500):
        """Признаки, чья корзина в месяце Dune давала ловушек в min_lift раз больше базы."""
        base = self.meta["base_rate"]
        out = []
        for f, e in self.meta.get("explain", {}).items():
            v = feats.get(f)
            if v is None:
                r, n = e.get("na_rate"), e.get("na_n", 0)
            else:
                edges = e["edges"]
                k = 0
                while k < len(edges) - 2 and v > edges[k + 1]:
                    k += 1
                r, n = e["rate"][k], e["n"][k]
            if r is not None and n >= min_n and r >= base * min_lift:
                out.append((r / base, f, v, r))
        out.sort(key=lambda t: -t[0])
        return [(f, v, r) for _, f, v, r in out[:top]]

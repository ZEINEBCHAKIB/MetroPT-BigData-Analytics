"""Dashboard MetroPT-3 : lit uniquement output/results/ (pas de Spark)."""
from pathlib import Path
import pandas as pd
import plotly.express as px
import streamlit as st

DOSSIER = Path(__file__).resolve().parents[1] / "output" / "results"
UNITES = {"TP2": "bar", "TP3": "bar", "H1": "bar", "DV_pressure": "bar", "Reservoirs": "bar",
          "Oil_temperature": "°C", "Motor_current": "A", "DV_eletric": "% en charge"}
ANALOG = [v for v in UNITES if v != "DV_eletric"]
ZONES = [("F1", "2020-04-18 00:00", "2020-04-19 00:00"), ("F2", "2020-05-29 23:30", "2020-05-30 06:01"),
         ("F3", "2020-06-05 10:00", "2020-06-07 14:31"), ("F4", "2020-07-15 14:30", "2020-07-15 19:01")]

st.set_page_config(page_title="MetroPT-3", layout="wide")


@st.cache_data
def lire(nom):
    return pd.read_parquet(DOSSIER / nom)


def charger(nom):
    if not (DOSSIER / nom).exists():
        st.error(f"Résultat manquant : {nom}. Exécutez les notebooks puis copiez les résultats.")
        st.stop()
    return lire(nom)


def courbe(df, var, pas_min, titre):
    """Courbe d'une variable ; la ligne est coupée aux trous de données."""
    if df.empty:
        st.info("Aucune mesure sur cette période.")
        return
    col = "DV_eletric_pct_1" if var == "DV_eletric" else f"{var}_mean"
    # Une fenêtre à cheval sur deux phases a deux lignes : on affiche la plus remplie
    d = df.sort_values(["window_start", "n_mesures"]).drop_duplicates("window_start", keep="last")
    grille = pd.date_range(d.window_start.min(), d.window_start.max(), freq=f"{pas_min}min")
    d = d.set_index("window_start").reindex(grille)
    fig = px.line(x=d.index, y=d[col], title=titre, labels={"x": "Date", "y": f"{var} ({UNITES[var]})"})
    fig.update_traces(connectgaps=False)
    for fid, debut, fin in ZONES:
        debut, fin = pd.Timestamp(debut), pd.Timestamp(fin)
        if fin >= grille[0] and debut <= grille[-1]:
            fig.add_vrect(x0=debut, x1=fin, fillcolor="red", opacity=0.2, line_width=0, annotation_text=fid)
    st.plotly_chart(fig)
    n = int(df.is_incomplete.sum())
    st.caption(f"Zone rouge = panne documentée. Une coupure = données absentes. "
               f"Fenêtres incomplètes (couverture < 80 %) : {n} sur {len(df)}.")


def vue_generale():
    g = charger("kpi_global").iloc[0]
    c = st.columns(4)
    c[0].metric("Mesures", f"{int(g.n_mesures):,}".replace(",", " "))
    c[1].metric("Pannes", int(g.nb_pannes))
    c[2].metric("Durée des pannes (h)", float(g.duree_totale_pannes_h))
    c[3].metric("Mesures en panne (%)", float(g.taux_mesures_en_panne_pct))
    st.write(f"Période : {g.date_debut} → {g.date_fin}")
    s = charger("kpi_statuts")
    st.plotly_chart(px.bar(s, x="failure_status", y="n_mesures", log_y=True,
                           title="Répartition des mesures par statut (échelle logarithmique)"))
    st.caption("« Normal » signifie seulement : hors des pannes documentées et de leurs fenêtres de 24 h.")
    st.subheader("Qualité des données")
    st.dataframe(charger("quality_report"), hide_index=True)


def analyse_pannes():
    fid = st.selectbox("Panne", ["F1", "F2", "F3", "F4"])
    phases = charger("kpi_phases")
    p = phases[phases.failure_id.isin([fid, "REF"])]
    cols = ["phase", "n_mesures", "coverage_pct", "DV_eletric_pct_1", "LPS_par_heure", "Oil_level_par_heure"]
    st.dataframe(p[cols + [f"{v}_mean" for v in ANALOG]], hide_index=True)
    st.caption("Vérifiez coverage_pct : une phase peu couverte est moins fiable.")

    var = st.selectbox("Variable", list(UNITES))
    k = charger("kpi_15min")
    debut, fin = next((pd.Timestamp(a), pd.Timestamp(b)) for f, a, b in ZONES if f == fid)
    jour = pd.Timedelta("24h")
    courbe(k[(k.window_start >= debut - jour) & (k.window_start < fin + jour)], var, 15,
           f"{var} : avant, pendant et après {fid}")

    phase = st.radio("Phase à classer", ["Before_Failure", "Failure", "After_Failure"], horizontal=True)
    e = charger("kpi_ecarts")
    e = e[(e.failure_id == fid) & (e.phase == phase)].dropna(subset=["ecart_standardise"])
    e = e.sort_values("ecart_standardise", key=abs)
    st.plotly_chart(px.bar(e, x="ecart_standardise", y="variable", orientation="h",
                           title="Écart à la normale (en écarts-types)"))
    st.caption("Plus la barre est longue, plus la variable s'éloigne de la référence Normal. "
               "Positif = plus élevé, négatif = plus bas.")

    st.subheader("En charge / hors charge")
    cy = charger("kpi_cycle")
    st.dataframe(cy[cy.failure_id.isin([fid, "REF"])].sort_values(["en_charge", "phase"]), hide_index=True)


def surveillance():
    type_f = st.radio("Type de fenêtre", ["Fixe 15 min", "Glissante 15 min (pas 5 min)"], horizontal=True)
    nom, pas = ("kpi_15min", 15) if type_f.startswith("Fixe") else ("kpi_sliding", 5)
    k = charger(nom)
    var = st.selectbox("Variable", list(UNITES))
    mini, maxi = k.window_start.min().date(), k.window_start.max().date()
    periode = st.date_input("Période", (pd.Timestamp("2020-05-28").date(), pd.Timestamp("2020-05-31").date()),
                            min_value=mini, max_value=maxi)
    if len(periode) != 2:
        st.stop()
    a, b = pd.Timestamp(periode[0]), pd.Timestamp(periode[1]) + pd.Timedelta("1D")
    courbe(k[(k.window_start >= a) & (k.window_start < b)], var, pas, f"{var} - moyenne par fenêtre")


def comparaison():
    var = st.selectbox("Variable", list(UNITES))
    p = charger("kpi_precursors")
    p = p[p.variable == var].sort_values("heure_rel")
    heures = range(int(p.heure_rel.min()), int(p.heure_rel.max()) + 1)
    # Une heure sans mesure reste vide : la ligne est coupée
    large = p.pivot(index="heure_rel", columns="failure_id", values="valeur").reindex(heures)
    fig = px.line(large, title=f"{var} : les pannes superposées",
                  labels={"value": f"{var} ({UNITES[var]})", "heure_rel": "Heures depuis le début de la panne"})
    fig.add_vline(x=0, line_dash="dash")
    fig.add_hline(y=float(p.valeur_normale.iloc[0]), line_dash="dot", annotation_text="Normal")
    st.plotly_chart(fig)
    st.caption("À gauche du trait vertical : avant la panne. À droite : pendant.")
    st.subheader("Signes observés dans les 24 h avant les pannes")
    st.dataframe(charger("kpi_signes"), hide_index=True)
    st.caption("Écart notable : au moins 1 écart-type. Un signe n'est commun que s'il revient sur plusieurs "
               "pannes. Avec 4 événements d'un seul compresseur, aucune prédiction ne peut être affirmée.")


PAGES = {"Vue générale": vue_generale, "Analyse des pannes": analyse_pannes,
         "Surveillance des capteurs": surveillance, "Comparaison des pannes": comparaison}
choix = st.sidebar.radio("Page", list(PAGES))
st.title(choix)
PAGES[choix]()

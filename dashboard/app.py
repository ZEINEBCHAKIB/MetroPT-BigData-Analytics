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
COULEURS = ["#22D3EE", "#FBBF24", "#A78BFA", "#34D399", "#F472B6"]

st.set_page_config(page_title="MetroPT-3", page_icon=":material/train:", layout="wide")


@st.cache_data
def lire(nom):
    return pd.read_parquet(DOSSIER / nom)


def charger(nom):
    if not (DOSSIER / nom).exists():
        st.error(f"Résultat manquant : {nom}. Exécutez les notebooks puis copiez les résultats.")
        st.stop()
    return lire(nom)


def afficher(fig, hauteur=380):
    """Style commun à tous les graphiques, dans une carte."""
    fig.update_layout(height=hauteur, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                      margin=dict(l=10, r=10, t=55, b=10), hoverlabel=dict(font_size=13),
                      legend=dict(orientation="h", y=-0.2, title_text=""))
    fig.update_xaxes(showgrid=False, zeroline=False)
    fig.update_yaxes(gridcolor="rgba(148,163,184,0.15)", zeroline=False)
    with st.container(border=True):
        st.plotly_chart(fig, use_container_width=True)


def tableau(df):
    st.dataframe(df, hide_index=True, use_container_width=True)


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
    fig = px.line(x=d.index, y=d[col], title=titre, labels={"x": "Date", "y": f"{var} ({UNITES[var]})"},
                  color_discrete_sequence=COULEURS)
    fig.update_traces(connectgaps=False, line_width=1.8)
    for fid, debut, fin in ZONES:
        debut, fin = pd.Timestamp(debut), pd.Timestamp(fin)
        if fin >= grille[0] and debut <= grille[-1]:
            fig.add_vrect(x0=debut, x1=fin, fillcolor="#F43F5E", opacity=0.22, line_width=0,
                          annotation_text=fid)
    afficher(fig, 420)
    n = int(df.is_incomplete.sum())
    st.caption(f"Zone rouge = panne documentée. Une coupure = données absentes. "
               f"Fenêtres incomplètes (couverture < 80 %) : {n} sur {len(df)}.")


def vue_generale():
    g = charger("kpi_global").iloc[0]
    c = st.columns(4)
    c[0].metric(":material/database: Mesures", f"{int(g.n_mesures):,}".replace(",", " "), border=True)
    c[1].metric(":material/warning: Pannes", int(g.nb_pannes), border=True)
    c[2].metric(":material/schedule: Durée des pannes (h)", float(g.duree_totale_pannes_h), border=True)
    c[3].metric(":material/percent: Mesures en panne (%)", float(g.taux_mesures_en_panne_pct), border=True)
    st.badge(f"Période : {g.date_debut} → {g.date_fin}", icon=":material/calendar_month:")
    gauche, droite = st.columns([3, 2], gap="medium")
    with gauche:
        s = charger("kpi_statuts")
        afficher(px.bar(s, x="failure_status", y="n_mesures", log_y=True, color_discrete_sequence=COULEURS,
                        title="Répartition des mesures par statut (échelle logarithmique)"))
        st.caption("« Normal » signifie seulement : hors des pannes documentées et de leurs fenêtres de 24 h.")
    with droite:
        st.subheader(":material/verified: Qualité des données")
        tableau(charger("quality_report"))


def analyse_pannes():
    fid = st.segmented_control("Panne", ["F1", "F2", "F3", "F4"], default="F1") or "F1"
    var = st.pills("Variable", list(UNITES), default="TP2") or "TP2"
    k = charger("kpi_15min")
    debut, fin = next((pd.Timestamp(a), pd.Timestamp(b)) for f, a, b in ZONES if f == fid)
    jour = pd.Timedelta("24h")
    courbe(k[(k.window_start >= debut - jour) & (k.window_start < fin + jour)], var, 15,
           f"{var} : avant, pendant et après {fid}")

    t_ecarts, t_phases, t_cycle = st.tabs([":material/bar_chart: Écarts à la normale",
                                           ":material/table: Phases",
                                           ":material/sync: En charge / hors charge"])
    with t_ecarts:
        phase = st.segmented_control("Phase à classer", ["Before_Failure", "Failure", "After_Failure"],
                                     default="Before_Failure") or "Before_Failure"
        e = charger("kpi_ecarts")
        e = e[(e.failure_id == fid) & (e.phase == phase)].dropna(subset=["ecart_standardise"])
        e = e.sort_values("ecart_standardise", key=abs)
        fig = px.bar(e, x="ecart_standardise", y="variable", orientation="h",
                     title="Écart à la normale (en écarts-types)")
        fig.update_traces(marker_color=["#FBBF24" if v > 0 else "#22D3EE" for v in e.ecart_standardise])
        afficher(fig)
        st.caption("Plus la barre est longue, plus la variable s'éloigne de la référence Normal. "
                   "Positif = plus élevé, négatif = plus bas.")
    with t_phases:
        phases = charger("kpi_phases")
        p = phases[phases.failure_id.isin([fid, "REF"])]
        cols = ["phase", "n_mesures", "coverage_pct", "DV_eletric_pct_1", "LPS_par_heure",
                "Oil_level_par_heure"]
        tableau(p[cols + [f"{v}_mean" for v in ANALOG]])
        st.caption("Vérifiez coverage_pct : une phase peu couverte est moins fiable.")
    with t_cycle:
        cy = charger("kpi_cycle")
        tableau(cy[cy.failure_id.isin([fid, "REF"])].sort_values(["en_charge", "phase"]))


def surveillance():
    with st.container(border=True):
        gauche, droite = st.columns(2)
        fixe = "Fixe 15 min"
        type_f = gauche.segmented_control("Type de fenêtre", [fixe, "Glissante 15 min (pas 5 min)"],
                                          default=fixe) or fixe
        nom, pas = ("kpi_15min", 15) if type_f == fixe else ("kpi_sliding", 5)
        k = charger(nom)
        mini, maxi = k.window_start.min().date(), k.window_start.max().date()
        periode = droite.date_input("Période", (pd.Timestamp("2020-05-28").date(),
                                                pd.Timestamp("2020-05-31").date()),
                                    min_value=mini, max_value=maxi)
        var = st.pills("Variable", list(UNITES), default="TP2") or "TP2"
    if len(periode) != 2:
        st.stop()
    a, b = pd.Timestamp(periode[0]), pd.Timestamp(periode[1]) + pd.Timedelta("1D")
    courbe(k[(k.window_start >= a) & (k.window_start < b)], var, pas, f"{var} - moyenne par fenêtre")


def comparaison():
    var = st.pills("Variable", list(UNITES), default="TP2") or "TP2"
    p = charger("kpi_precursors")
    p = p[p.variable == var].sort_values("heure_rel")
    heures = range(int(p.heure_rel.min()), int(p.heure_rel.max()) + 1)
    # Une heure sans mesure reste vide : la ligne est coupée
    large = p.pivot(index="heure_rel", columns="failure_id", values="valeur").reindex(heures)
    fig = px.line(large, title=f"{var} : les pannes superposées", color_discrete_sequence=COULEURS,
                  labels={"value": f"{var} ({UNITES[var]})", "heure_rel": "Heures depuis le début de la panne"})
    fig.add_vline(x=0, line_dash="dash", line_color="#F43F5E")
    fig.add_hline(y=float(p.valeur_normale.iloc[0]), line_dash="dot", annotation_text="Normal")
    fig.update_layout(hovermode="x unified")
    afficher(fig, 440)
    st.caption("À gauche du trait vertical : avant la panne. À droite : pendant.")
    st.subheader(":material/search: Signes observés dans les 24 h avant les pannes")
    tableau(charger("kpi_signes"))
    st.caption("Écart notable : au moins 1 écart-type. Un signe n'est commun que s'il revient sur plusieurs "
               "pannes. Avec 4 événements d'un seul compresseur, aucune prédiction ne peut être affirmée.")


page = st.navigation([
    st.Page(vue_generale, title="Vue générale", icon=":material/dashboard:"),
    st.Page(analyse_pannes, title="Analyse des pannes", icon=":material/troubleshoot:"),
    st.Page(surveillance, title="Surveillance des capteurs", icon=":material/sensors:"),
    st.Page(comparaison, title="Comparaison des pannes", icon=":material/compare_arrows:"),
], position="top")
st.title(page.title)
st.caption("MetroPT-3 · suivi du compresseur")
page.run()

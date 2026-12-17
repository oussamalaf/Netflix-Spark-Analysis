
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

# Chemins du projet
ROOT = Path(__file__).resolve().parent.parent

STATISTICS = ROOT / "output" / "statistics"
CHARTS = ROOT / "output" / "charts"

CHARTS.mkdir(parents=True, exist_ok=True)

# Identite visuelle Netflix
RED = "#E50914"
BLACK = "#141414"
WHITE = "#FFFFFF"
GRAY = "#737373"

plt.rcParams.update({
    "figure.facecolor": BLACK,
    "axes.facecolor": BLACK,
    "savefig.facecolor": BLACK,
    "text.color": WHITE,
    "axes.labelcolor": WHITE,
    "axes.edgecolor": GRAY,
    "xtick.color": WHITE,
    "ytick.color": WHITE,
    "font.family": "DejaVu Sans",
    "font.size": 11,
    "axes.titleweight": "bold"
})


# Lecture des fichiers CSV generes par Spark
def load_csv(folder_name):

    folder = STATISTICS / folder_name
    files = sorted(folder.glob("part-*.csv"))

    if len(files) != 1:
        raise RuntimeError(
            f"Un seul fichier CSV attendu dans {folder}, "
            f"{len(files)} trouve(s)."
        )

    data = pd.read_csv(files[0])

    print(f"CSV charge : {folder_name}")
    print(f"Nombre de lignes : {len(data)}")

    return data


# Sauvegarde des graphiques
def save_chart(fig, filename):

    path = CHARTS / filename

    fig.tight_layout(pad=2.5)

    fig.savefig(
        path,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    print(f"Graphique genere : {filename}")


# GRAPHIQUE 1 : Films et series
def chart_content_types():

    data = load_csv("content_types")

    data = data.set_index("type").loc[
        ["Movie", "TV Show"]
    ].reset_index()

    total = data["total"].sum()

    fig, ax = plt.subplots(figsize=(10, 7))

    ax.pie(
        data["total"],
        labels=["Films", "Series"],
        colors=[RED, GRAY],
        autopct="%1.2f%%",
        startangle=90,
        pctdistance=0.78,
        wedgeprops={
            "width": 0.38,
            "edgecolor": BLACK
        },
        textprops={
            "color": WHITE,
            "fontsize": 13
        }
    )

    ax.text(
        0, 0.06,
        f"{total:,}".replace(",", " "),
        ha="center",
        fontsize=30,
        fontweight="bold"
    )

    ax.text(
        0, -0.15,
        "Contenus",
        ha="center",
        fontsize=13,
        color="#BBBBBB"
    )

    ax.set_title(
        "NETFLIX | Repartition des contenus",
        fontsize=19,
        pad=25
    )

    save_chart(fig, "01_content_types.png")


# GRAPHIQUE 2 : Top 10 des pays
def chart_top_countries():

    data = load_csv("top_countries")
    data = data.sort_values("total")

    fig, ax = plt.subplots(figsize=(12, 7))

    bars = ax.barh(
        data["country"],
        data["total"],
        color=RED,
        height=0.65
    )

    ax.bar_label(
        bars,
        padding=6,
        color=WHITE
    )

    ax.set_xlim(0, data["total"].max() * 1.18)

    ax.set_title(
        "NETFLIX | Top 10 des pays de production",
        fontsize=19,
        pad=20
    )

    ax.set_xlabel("Nombre de contenus")

    ax.spines[["top", "right", "left"]].set_visible(False)

    ax.grid(
        axis="x",
        alpha=0.12,
        color=WHITE
    )

    ax.set_axisbelow(True)

    save_chart(fig, "02_top_countries.png")


# GRAPHIQUE 3 : Evolution des annees de sortie
def chart_release_years():

    data = load_csv("release_years")
    data = data.sort_values("release_year")

    # Inclure les annees sans contenu
    years = range(
        int(data["release_year"].min()),
        int(data["release_year"].max()) + 1
    )

    data = (
        data.set_index("release_year")
        .reindex(years, fill_value=0)
        .rename_axis("release_year")
        .reset_index()
    )

    fig, ax = plt.subplots(figsize=(14, 7))

    ax.plot(
        data["release_year"],
        data["total"],
        color=RED,
        linewidth=2.5
    )

    ax.fill_between(
        data["release_year"],
        data["total"],
        color=RED,
        alpha=0.15
    )

    peak = data.loc[data["total"].idxmax()]

    ax.scatter(
        peak["release_year"],
        peak["total"],
        color=WHITE,
        s=65,
        zorder=5
    )

    ax.annotate(
        f"{int(peak['release_year'])} : "
        f"{int(peak['total'])} contenus",
        xy=(peak["release_year"], peak["total"]),
        xytext=(-130, 15),
        textcoords="offset points",
        color=WHITE,
        arrowprops={
            "arrowstyle": "->",
            "color": WHITE
        }
    )

    ax.set_title(
        "NETFLIX | Evolution des annees de sortie",
        fontsize=19,
        pad=20
    )

    ax.set_xlabel("Annee de sortie")
    ax.set_ylabel("Nombre de contenus")
    ax.set_ylim(0, data["total"].max() * 1.18)

    ax.grid(alpha=0.12, color=WHITE)

    ax.spines[["top", "right"]].set_visible(False)

    save_chart(fig, "03_release_years.png")


# GRAPHIQUE 4 : Top 10 des genres
def chart_top_genres():

    data = load_csv("top_genres")
    data = data.sort_values("total")

    fig, ax = plt.subplots(figsize=(13, 8))

    bars = ax.barh(
        data["genre"],
        data["total"],
        color=RED,
        height=0.65
    )

    ax.bar_label(
        bars,
        padding=6,
        color=WHITE
    )

    ax.set_xlim(0, data["total"].max() * 1.20)

    ax.set_title(
        "NETFLIX | Top 10 des genres",
        fontsize=19,
        pad=20
    )

    ax.set_xlabel("Nombre de contenus")

    ax.spines[["top", "right", "left"]].set_visible(False)

    ax.grid(
        axis="x",
        alpha=0.12,
        color=WHITE
    )

    ax.set_axisbelow(True)

    save_chart(fig, "04_top_genres.png")



# GRAPHIQUE 5 : Classifications d'age
def chart_ratings():

    data = load_csv("ratings")
    data = data.sort_values("total")

    fig, ax = plt.subplots(figsize=(12, 8))

    bars = ax.barh(
        data["rating"],
        data["total"],
        color=RED,
        height=0.65
    )

    ax.bar_label(bars, padding=6, color=WHITE)

    ax.set_xlim(0, data["total"].max() * 1.18)

    ax.set_title(
        "NETFLIX | Classifications d'age",
        fontsize=19,
        pad=20
    )

    ax.set_xlabel("Nombre de contenus")
    ax.grid(axis="x", alpha=0.12, color=WHITE)
    ax.set_axisbelow(True)

    ax.spines[["top", "right", "left"]].set_visible(False)

    save_chart(fig, "05_ratings.png")


# GRAPHIQUE 6 : Distribution des durees
def chart_movie_durations():

    data = load_csv("movie_durations")

    total = data["total"].sum()

    average = (
        data["duration_minutes"] * data["total"]
    ).sum() / total

    fig, ax = plt.subplots(figsize=(13, 7))

    ax.hist(
        data["duration_minutes"],
        weights=data["total"],
        bins=range(
            0,
            int(data["duration_minutes"].max()) + 11,
            10
        ),
        color=RED,
        edgecolor=BLACK,
        alpha=0.9
    )

    ax.axvline(
        average,
        color=WHITE,
        linestyle="--",
        linewidth=2,
        label=f"Moyenne : {average:.2f} min"
    )

    ax.set_title(
        "NETFLIX | Distribution des durees des films",
        fontsize=19,
        pad=20
    )

    ax.set_xlabel("Duree en minutes")
    ax.set_ylabel("Nombre de films")
    ax.legend(facecolor=BLACK, edgecolor=GRAY)

    ax.grid(axis="y", alpha=0.12, color=WHITE)
    ax.set_axisbelow(True)

    ax.spines[["top", "right"]].set_visible(False)

    print(f"Films analyses : {total}")
    print(f"Duree moyenne : {average:.2f} minutes")

    save_chart(fig, "06_movie_durations.png")


# GRAPHIQUE 7 : Evolution annuelle des ajouts
def chart_yearly_additions():

    data = load_csv("yearly_additions")
    data = data.sort_values("year_added")

    fig, ax = plt.subplots(figsize=(14, 7))

    ax.bar(
        data["year_added"],
        data["films"],
        color=RED,
        label="Films"
    )

    ax.bar(
        data["year_added"],
        data["series"],
        bottom=data["films"],
        color=GRAY,
        label="Series"
    )

    peak = data.loc[data["total"].idxmax()]

    ax.annotate(
        f"{int(peak['year_added'])} : {int(peak['total']):,} contenus".replace(",", " "),
        xy=(peak["year_added"], peak["total"]),
        xytext=(0, 20),
        textcoords="offset points",
        ha="center",
        color=WHITE,
        arrowprops={
            "arrowstyle": "->",
            "color": WHITE
        }
    )

    ax.set_title(
        "NETFLIX | Evolution annuelle des ajouts",
        fontsize=19,
        pad=20
    )

    ax.set_xlabel("Annee d'ajout")
    ax.set_ylabel("Nombre de contenus")

    ax.set_xticks(data["year_added"])
    ax.tick_params(axis="x", rotation=45)

    ax.set_ylim(0, data["total"].max() * 1.22)

    ax.legend(facecolor=BLACK, edgecolor=GRAY)
    ax.grid(axis="y", alpha=0.12, color=WHITE)
    ax.set_axisbelow(True)

    ax.spines[["top", "right"]].set_visible(False)

    print(f"Total des ajouts : {data['total'].sum()}")

    save_chart(fig, "07_yearly_additions.png")


# GRAPHIQUE 8 : Evolution mensuelle
def chart_monthly_additions():

    data = load_csv("monthly_additions")

    data["year_month"] = pd.to_datetime(
        data["year_month"],
        format="%Y-%m"
    )

    data = data.sort_values("year_month")

    # Inclure les mois sans ajout enregistre
    months = pd.date_range(
        start=data["year_month"].min(),
        end=data["year_month"].max(),
        freq="MS"
    )

    data = (
        data.set_index("year_month")
        .reindex(months, fill_value=0)
        .rename_axis("year_month")
        .reset_index()
    )

    fig, ax = plt.subplots(figsize=(15, 7))

    ax.plot(
        data["year_month"],
        data["total"],
        color=RED,
        linewidth=2
    )

    ax.fill_between(
        data["year_month"],
        data["total"],
        color=RED,
        alpha=0.18
    )

    peak = data.loc[data["total"].idxmax()]

    ax.scatter(
        peak["year_month"],
        peak["total"],
        color=WHITE,
        s=65,
        zorder=5
    )

    ax.annotate(
        f"{peak['year_month']:%Y-%m} : "
        f"{int(peak['total'])} contenus",
        xy=(peak["year_month"], peak["total"]),
        xytext=(-100, 20),
        textcoords="offset points",
        color=WHITE,
        arrowprops={
            "arrowstyle": "->",
            "color": WHITE
        }
    )

    ax.set_title(
        "NETFLIX | Evolution mensuelle des ajouts",
        fontsize=19,
        pad=20
    )

    ax.set_xlabel("Date d'ajout")
    ax.set_ylabel("Nombre de contenus")

    ax.set_ylim(0, data["total"].max() * 1.22)

    ax.grid(alpha=0.12, color=WHITE)

    ax.spines[["top", "right"]].set_visible(False)

    print(f"Total des ajouts mensuels : {data['total'].sum()}")

    save_chart(fig, "08_monthly_additions.png")


# Programme principal
def main():

    print("=" * 50)
    print("NETFLIX BIG DATA - VISUALISATION")
    print("=" * 50)

    chart_content_types()
    chart_top_countries()
    chart_release_years()
    chart_top_genres()

    chart_ratings()
    chart_movie_durations()
    chart_yearly_additions()
    chart_monthly_additions()

    print("=" * 50)
    print("Les 8 graphiques ont ete generes !")
    print(f"Destination : {CHARTS}")
    print("=" * 50)


if __name__ == "__main__":
    main()

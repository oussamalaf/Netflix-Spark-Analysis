
from pathlib import Path

import pandas as pd
import streamlit as st
import plotly.express as px

# Configuration de la page
st.set_page_config(
    page_title="Netflix Big Data Analytics",
    page_icon="🎬",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Chemin du dataset nettoye par Spark
ROOT = Path(__file__).resolve().parent.parent
DATA_PATH = ROOT / "output" / "cleaned_data" / "netflix_cleaned"

# Chargement des donnees
@st.cache_data
def load_data(files):
    return pd.concat(
        [pd.read_csv(file) for file in files],
        ignore_index=True
    )

# En-tete
st.title("NETFLIX | Big Data Analytics")

st.caption(
    "Dashboard interactif — Apache Spark, Java et Python"
)

st.divider()

# Verification du dataset
files = sorted(DATA_PATH.glob("part-*.csv"))

if not files:
    st.error("Dataset nettoye introuvable.")
    st.info("Executez le projet Apache Spark avant le dashboard.")
    st.stop()

# Chargement
df = load_data([
    str(file) for file in files
])


# ==============================
# FILTRES INTERACTIFS
# ==============================

st.sidebar.title("NETFLIX")
st.sidebar.caption("Big Data Analytics")
st.sidebar.divider()
st.sidebar.header("Filtres du catalogue")

# Extraction des valeurs multiples
def split_values(value):
    if pd.isna(value):
        return []

    return [
        item.strip()
        for item in str(value).split(",")
        if item.strip()
    ]


# Filtre par type
selected_type = st.sidebar.radio(
    "Type de contenu",
    ["Tous", "Films", "Séries"]
)

# Filtre par pays
countries = sorted({
    country
    for value in df["country"]
    for country in split_values(value)
})

selected_countries = st.sidebar.multiselect(
    "Pays de production",
    countries,
    placeholder="Tous les pays"
)

# Filtre par genre
genres = sorted({
    genre
    for value in df["listed_in"]
    for genre in split_values(value)
})

selected_genres = st.sidebar.multiselect(
    "Genres",
    genres,
    placeholder="Tous les genres"
)

# Filtre par annee de sortie
min_year = int(df["release_year"].min())
max_year = int(df["release_year"].max())

selected_years = st.sidebar.slider(
    "Années de sortie",
    min_value=min_year,
    max_value=max_year,
    value=(min_year, max_year)
)

# ==============================
# APPLICATION DES FILTRES
# ==============================

filtered_df = df.copy()

if selected_type == "Films":
    filtered_df = filtered_df[
        filtered_df["type"] == "Movie"
    ]

elif selected_type == "Séries":
    filtered_df = filtered_df[
        filtered_df["type"] == "TV Show"
    ]

if selected_countries:
    filtered_df = filtered_df[
        filtered_df["country"].apply(
            lambda value: any(
                country in split_values(value)
                for country in selected_countries
            )
        )
    ]

if selected_genres:
    filtered_df = filtered_df[
        filtered_df["listed_in"].apply(
            lambda value: any(
                genre in split_values(value)
                for genre in selected_genres
            )
        )
    ]

filtered_df = filtered_df[
    filtered_df["release_year"].between(
        selected_years[0],
        selected_years[1]
    )
]

# ==============================
# INDICATEURS DYNAMIQUES
# ==============================

total = len(filtered_df)

movies = filtered_df[
    filtered_df["type"] == "Movie"
]

series = filtered_df[
    filtered_df["type"] == "TV Show"
]

st.subheader("Vue d'ensemble du catalogue")

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total des contenus", f"{total:,}")
col2.metric("Films", f"{len(movies):,}")
col3.metric("Séries", f"{len(series):,}")

percentage = (
    total / len(df) * 100
    if len(df) else 0
)

col4.metric(
    "Part du catalogue",
    f"{percentage:.2f} %"
)

st.progress(min(percentage / 100, 1.0))

st.divider()

if filtered_df.empty:
    st.warning(
        "Aucun contenu ne correspond aux filtres."
    )
    st.stop()

# ==============================
# PREMIER GRAPHIQUE INTERACTIF
# ==============================

st.subheader("Répartition des films et séries")

content_counts = (
    filtered_df["type"]
    .value_counts()
    .rename_axis("type")
    .reset_index(name="total")
)

fig = px.pie(
    content_counts,
    names="type",
    values="total",
    hole=0.65,
    color="type",
    color_discrete_map={
        "Movie": "#E50914",
        "TV Show": "#777777"
    },
    template="plotly_dark"
)

fig.update_layout(
    paper_bgcolor="#141414",
    plot_bgcolor="#141414",
    annotations=[
        dict(
            text=f"{total:,}",
            x=0.5,
            y=0.5,
            font_size=28,
            showarrow=False
        )
    ]
)

fig.update_traces(
    textposition="inside",
    textinfo="percent+label"
)

st.plotly_chart(fig, width="stretch")

st.divider()


# ==============================
# ANALYSES GEOGRAPHIQUES ET GENRES
# ==============================

def count_categories(data, column):

    categories = data[["show_id", column]].copy()

    categories[column] = categories[column].apply(
        split_values
    )

    categories = categories.explode(column)

    categories = categories.dropna(subset=[column])

    categories = categories[
        ~categories[column].isin(["Unknown", ""])
    ]

    categories = categories.drop_duplicates(
        subset=["show_id", column]
    )

    return (
        categories.groupby(column)
        .size()
        .reset_index(name="total")
        .sort_values("total", ascending=False)
        .head(10)
    )


# Deux graphiques cote a cote
left, right = st.columns(2)

# Graphique 2 : Top pays
with left:

    st.subheader("Top 10 des pays")

    country_counts = count_categories(
        filtered_df, "country"
    )

    fig_countries = px.bar(
        country_counts.sort_values("total"),
        x="total",
        y="country",
        orientation="h",
        text="total",
        template="plotly_dark",
        color_discrete_sequence=["#E50914"],
        labels={
            "total": "Nombre de contenus",
            "country": "Pays"
        }
    )

    fig_countries.update_layout(
        paper_bgcolor="#141414",
        plot_bgcolor="#141414",
        height=450
    )

    fig_countries.update_traces(
        textposition="outside",
        cliponaxis=False
    )

    fig_countries.update_layout(
        margin=dict(r=65)
    )
    st.plotly_chart(
        fig_countries,
        width="stretch"
    )


# Graphique 3 : Top genres
with right:

    st.subheader("Top 10 des genres")

    genre_counts = count_categories(
        filtered_df, "listed_in"
    )

    fig_genres = px.bar(
        genre_counts.sort_values("total"),
        x="total",
        y="listed_in",
        orientation="h",
        text="total",
        template="plotly_dark",
        color_discrete_sequence=["#E50914"],
        labels={
            "total": "Nombre de contenus",
            "listed_in": "Genre"
        }
    )

    fig_genres.update_layout(
        paper_bgcolor="#141414",
        plot_bgcolor="#141414",
        height=450
    )

    fig_genres.update_traces(
        textposition="outside",
        cliponaxis=False
    )

    fig_genres.update_layout(
        margin=dict(r=65)
    )

    st.plotly_chart(
        fig_genres,
        width="stretch"
    )

st.divider()

# ==============================
# GRAPHIQUE 4 : ANNEES DE SORTIE
# ==============================

st.subheader("Évolution des années de sortie")

year_counts = (
    filtered_df.groupby("release_year")
    .size()
    .reset_index(name="total")
    .sort_values("release_year")
)

fig_years = px.area(
    year_counts,
    x="release_year",
    y="total",
    template="plotly_dark",
    color_discrete_sequence=["#E50914"],
    labels={
        "release_year": "Année de sortie",
        "total": "Nombre de contenus"
    }
)

fig_years.update_layout(
    paper_bgcolor="#141414",
    plot_bgcolor="#141414",
    height=420,
    hovermode="x unified"
)

fig_years.update_traces(
    line_width=3
)

st.plotly_chart(
    fig_years,
    width="stretch"
)

st.divider()

# CLASSIFICATIONS ET DUREES DES FILMS

st.divider()

col5, col6 = st.columns(2)

with col5:

    st.subheader("Classification des contenus")

    ratings = (
        filtered_df["rating"]
        .dropna()
        .astype(str)
        .str.strip()
    )

    ratings = ratings[
        ~ratings.str.lower().isin(
            ["unknown", "", "null", "nan"]
        )
    ]

    ratings = ratings[
        ~ratings.str.fullmatch(r"\d+\s*min", case=False)
    ]

    rating_counts = (
        ratings.value_counts()
        .rename_axis("Classification")
        .reset_index(name="Nombre")
    )

    fig_ratings = px.bar(
        rating_counts,
        x="Classification",
        y="Nombre",
        color_discrete_sequence=["#E50914"]
    )

    fig_ratings.update_layout(
        template="plotly_dark",
        paper_bgcolor="#141414",
        plot_bgcolor="#141414",
        height=450,
        yaxis_title="Nombre de contenus"
    )

    st.plotly_chart(
        fig_ratings,
        width="stretch"
    )


with col6:

    st.subheader("Distribution des durées des films")

    movie_data = filtered_df[
        filtered_df["type"] == "Movie"
    ].copy()

    if not movie_data.empty:

        movie_data["minutes"] = pd.to_numeric(
            movie_data["duration"]
            .astype(str)
            .str.extract(r"(\d+)")[0],
            errors="coerce"
        )

        movie_data = movie_data.dropna(
            subset=["minutes"]
        )

        if not movie_data.empty:

            fig_duration = px.histogram(
                movie_data,
                x="minutes",
                nbins=30,
                color_discrete_sequence=["#E50914"]
            )

            fig_duration.update_layout(
                template="plotly_dark",
                paper_bgcolor="#141414",
                plot_bgcolor="#141414",
                height=450,
                xaxis_title="Durée en minutes",
                yaxis_title="Nombre de films",
                bargap=0.05
            )

            st.plotly_chart(
                fig_duration,
                width="stretch"
            )

        else:
            st.info("Aucune durée valide disponible.")

    else:
        st.info("Aucun film ne correspond aux filtres.")

# EVOLUTION DES AJOUTS SUR NETFLIX

st.divider()

addition_data = filtered_df.copy()

addition_data["parsed_date"] = pd.to_datetime(
    addition_data["date_added"].astype("string").str.strip(),
    format="mixed",
    errors="coerce"
)

addition_data = addition_data.dropna(
    subset=["parsed_date"]
)

if not addition_data.empty:

    addition_data["year_added"] = (
        addition_data["parsed_date"].dt.year
    )

    addition_data["month_added"] = (
        addition_data["parsed_date"].dt.month
    )

    col7, col8 = st.columns(2)

    # GRAPHIQUE 7 : AJOUTS ANNUELS

    with col7:

        st.subheader("Ajouts annuels sur Netflix")

        yearly_counts = (
            addition_data.groupby("year_added")
            .size()
            .reset_index(name="Nombre")
            .sort_values("year_added")
        )

        fig_yearly = px.line(
            yearly_counts,
            x="year_added",
            y="Nombre",
            markers=True,
            color_discrete_sequence=["#E50914"]
        )

        fig_yearly.update_layout(
            template="plotly_dark",
            paper_bgcolor="#141414",
            plot_bgcolor="#141414",
            height=450,
            xaxis_title="Année d'ajout",
            yaxis_title="Nombre de contenus"
        )

        st.plotly_chart(
            fig_yearly,
            width="stretch"
        )

    # GRAPHIQUE 8 : AJOUTS MENSUELS

    with col8:

        st.subheader("Répartition mensuelle des ajouts")

        months = [
            "Jan", "Fév", "Mar", "Avr",
            "Mai", "Juin", "Juil", "Août",
            "Sep", "Oct", "Nov", "Déc"
        ]

        monthly_counts = (
            addition_data.groupby("month_added")
            .size()
            .reindex(range(1, 13), fill_value=0)
            .reset_index(name="Nombre")
        )

        monthly_counts["Mois"] = months

        fig_monthly = px.bar(
            monthly_counts,
            x="Mois",
            y="Nombre",
            color_discrete_sequence=["#E50914"]
        )

        fig_monthly.update_layout(
            template="plotly_dark",
            paper_bgcolor="#141414",
            plot_bgcolor="#141414",
            height=450,
            xaxis_title="Mois",
            yaxis_title="Nombre de contenus"
        )

        st.plotly_chart(
            fig_monthly,
            width="stretch"
        )

else:

    st.info("Aucune date d'ajout valide pour ces filtres.")

st.divider()

# APERCU DU CATALOGUE FILTRE

st.subheader("Catalogue Netflix")

search = st.text_input(
    "Rechercher un film ou une série",
    placeholder="Exemple : Breaking Bad, Stranger Things..."
)

catalogue = filtered_df.copy()

if search.strip():

    catalogue = catalogue[
        catalogue["title"].astype("string").str.contains(
            search.strip(),
            case=False,
            regex=False,
            na=False
        )
    ]

st.caption(
    f"{len(catalogue):,} contenus correspondent à votre recherche."
)

display_columns = {
    "title": "Titre",
    "type": "Type",
    "release_year": "Année de sortie",
    "country": "Pays",
    "rating": "Classification",
    "duration": "Durée",
    "listed_in": "Genres",
    "director": "Réalisateur",
    "date_added": "Date d'ajout",
    "cast": "Acteurs",
    "description": "Description"
}

available_columns = [
    col for col in display_columns
    if col in catalogue.columns
]

display_data = catalogue[
    available_columns
].rename(columns=display_columns)

if catalogue.empty:

    st.warning("Aucun contenu trouvé.")

else:

    st.dataframe(
        display_data,
        width="stretch",
        height=min(450, max(120, 38 * (len(display_data) + 1))),
        hide_index=True
    )

    csv_data = catalogue.to_csv(
        index=False
    ).encode("utf-8-sig")

    st.download_button(
        label="Télécharger les résultats (CSV)",
        data=csv_data,
        file_name="netflix_catalogue_filtre.csv",
        mime="text/csv"
    )

# PIED DE PAGE

st.divider()

st.markdown("#### Équipe du projet")

st.caption(
    "Zakaria Ouahdani · Ziad Ouizid · "
    "Oussama Lafouyri · Nada El Ayadi"
)

st.caption(
    "Projet académique Big Data Analytics | "
    "Apache Spark · Java · Python · Streamlit"
)

st.caption(
    "Analyse basée sur un jeu de données historique du catalogue Netflix."
)